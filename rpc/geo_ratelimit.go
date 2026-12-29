package rpc

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/Monster-Box/Baigram/database"
)

// 位置相关 RPC（地图缩略图、场馆搜索、位置/场馆消息）的按用户限速。
// 生产走 Redis 滑动窗口（allowUserRate）；测试或未配置 Redis 时用进程内兜底限速器。

const (
	geoRateWindow       = time.Minute
	geoRateMaxEntries   = 8192
	webFileUserRateMax  = 60  // upload.getWebFile 每分钟每用户上限（分片下载通常只需几张）
	venueSearchRateMax  = 30  // messages.getInlineBotResults 每分钟每用户上限
	geoWriteUserRateMax = 120 // uploadMedia/sendMedia 发位置/场馆每分钟每用户上限（限制孤儿行增速）
	// webFileGlobalRateMax 是全站每分钟 upload.getWebFile 请求上限（含分片）：多账号刷图时
	// 全站地图降级为 FLOOD_WAIT，保护 256 个 RPC worker 不被渲染等待占满。
	webFileGlobalRateMax = 600
	// geoWriteGlobalRateMax 是全站每分钟新建 geo_points/venues 行数上限（按媒体条数计）。
	// 低于孤儿清理能力（2 张表各 200 行/min = 400/min），保证 24h 保留窗口之后清理能追上，
	// 防止多账号并发刷位置/场馆导致表无界增长。
	geoWriteGlobalRateMax = 300
	// geoGlobalRateUserID 是进程内全局限速使用的保留键（不与真实用户 ID 冲突）。
	geoGlobalRateUserID int64 = -1
)

type geoRateEntry struct {
	start time.Time
	count int
}

type geoRateKey struct {
	bucket string
	userID int64
}

type geoRateLimiter struct {
	mu      sync.Mutex
	entries map[geoRateKey]geoRateEntry
	lastGC  time.Time
}

// take 尝试消耗一次配额；超限时返回 (false, retrySeconds)。表规模有上限，过期项周期清理。
func (l *geoRateLimiter) take(bucket string, userID int64, max int, now time.Time) (bool, int) {
	if userID == 0 {
		return false, int(geoRateWindow / time.Second)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = make(map[geoRateKey]geoRateEntry)
	}
	if l.lastGC.IsZero() || now.Sub(l.lastGC) >= geoRateWindow || len(l.entries) >= geoRateMaxEntries {
		for k, e := range l.entries {
			if now.Sub(e.start) >= geoRateWindow {
				delete(l.entries, k)
			}
		}
		l.lastGC = now
	}
	key := geoRateKey{bucket: bucket, userID: userID}
	if _, ok := l.entries[key]; !ok && len(l.entries) >= geoRateMaxEntries {
		return false, int(geoRateWindow / time.Second)
	}
	entry, ok := l.entries[key]
	if !ok || now.Sub(entry.start) >= geoRateWindow {
		l.entries[key] = geoRateEntry{start: now, count: 1}
		return true, 0
	}
	if entry.count >= max {
		remaining := geoRateWindow - now.Sub(entry.start)
		retry := int((remaining + time.Second - 1) / time.Second)
		if retry < 1 {
			retry = 1
		}
		return false, retry
	}
	entry.count++
	l.entries[key] = entry
	return true, 0
}

// takeN 一次消耗 n 个配额（按媒体条数计），不足时整批拒绝不扣减。
func (l *geoRateLimiter) takeN(bucket string, userID int64, max, n int, now time.Time) (bool, int) {
	if n <= 1 {
		return l.take(bucket, userID, max, now)
	}
	if userID == 0 {
		return false, int(geoRateWindow / time.Second)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = make(map[geoRateKey]geoRateEntry)
	}
	if l.lastGC.IsZero() || now.Sub(l.lastGC) >= geoRateWindow || len(l.entries) >= geoRateMaxEntries {
		for k, e := range l.entries {
			if now.Sub(e.start) >= geoRateWindow {
				delete(l.entries, k)
			}
		}
		l.lastGC = now
	}
	key := geoRateKey{bucket: bucket, userID: userID}
	if _, ok := l.entries[key]; !ok && len(l.entries) >= geoRateMaxEntries {
		return false, int(geoRateWindow / time.Second)
	}
	entry, ok := l.entries[key]
	if !ok || now.Sub(entry.start) >= geoRateWindow {
		l.entries[key] = geoRateEntry{start: now, count: n}
		return true, 0
	}
	if entry.count+n > max {
		remaining := geoRateWindow - now.Sub(entry.start)
		retry := int((remaining + time.Second - 1) / time.Second)
		if retry < 1 {
			retry = 1
		}
		return false, retry
	}
	entry.count += n
	l.entries[key] = entry
	return true, 0
}

func (d *Dispatcher) allowGeoRate(ctx context.Context, st *database.Store, bucket string, userID int64, max int) error {
	if st != nil && st.Redis != nil {
		return d.allowUserRate(ctx, st, bucket, userID, max)
	}
	ok, retry := d.geoRate.take(bucket, userID, max, time.Now())
	if ok {
		return nil
	}
	return authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
}

// allowWebFileRate 是 upload.getWebFile 的准入：先按用户限速（Redis 滑动窗口），
// 再过一道进程内全站限速，防止大量账号同时刷图占满渲染槽位。
func (d *Dispatcher) allowWebFileRate(ctx context.Context, st *database.Store, userID int64) error {
	if err := d.allowGeoRate(ctx, st, "webfile", userID, webFileUserRateMax); err != nil {
		return err
	}
	if ok, retry := d.geoRate.take("webfile-global", geoGlobalRateUserID, webFileGlobalRateMax, time.Now()); !ok {
		return authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
	}
	return nil
}

// allowGeoRateN 一次消耗 n 个配额（n 条媒体就消耗 n 个），防止相册一次请求创建多行归避按请求计数。
func (d *Dispatcher) allowGeoRateN(ctx context.Context, st *database.Store, bucket string, userID int64, max, n int) error {
	if n <= 1 {
		if err := d.allowGeoRate(ctx, st, bucket, userID, max); err != nil {
			return err
		}
	} else if st != nil && st.Redis != nil {
		// 每条媒体单独走一次 Redis 滑动窗口（每次调用时间戳不同，不会覆盖同一成员）。
		for i := 0; i < n; i++ {
			if err := d.allowUserRate(ctx, st, bucket, userID, max); err != nil {
				return err
			}
		}
	} else if ok, retry := d.geoRate.takeN(bucket, userID, max, n, time.Now()); !ok {
		return authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
	}
	// geo 写入再叠加一道全站配额（进程内），把表增长约束在孤儿清理能力以内。
	if bucket == "geowrite" {
		if ok, retry := d.geoRate.takeN("geowrite-global", geoGlobalRateUserID, geoWriteGlobalRateMax, n, time.Now()); !ok {
			return authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
		}
	}
	return nil
}
