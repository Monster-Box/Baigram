package main

import (
	"bufio"
	"context"
	"errors"
	"fmt" //add fmt
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	admin "github.com/Monster-Box/Baigram/admin/go"
	"github.com/Monster-Box/Baigram/clientcompat"
	"github.com/Monster-Box/Baigram/database" //数据库
	"github.com/Monster-Box/Baigram/gateway"
	"github.com/Monster-Box/Baigram/geoip" //查询ip地理位置
	"github.com/Monster-Box/Baigram/livestream"
	"github.com/Monster-Box/Baigram/media"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/phone"
	"github.com/Monster-Box/Baigram/rpc"
	"github.com/Monster-Box/Baigram/sfu"
)

// 读.env配置文件
func readEnv(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	out := make(map[string]string)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if k != "" {
			out[k] = v
		}
	}
	return out, sc.Err() //err
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// 监听manifest改动, 变了就hot reload语言包
func watchLangPacks(dir string) {
	manifest := filepath.Join(dir, "manifest.json")
	var last time.Time
	if fi, err := os.Stat(manifest); err == nil {
		last = fi.ModTime()
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		fi, err := os.Stat(manifest)
		if err != nil || !fi.ModTime().After(last) {
			continue
		}
		last = fi.ModTime()
		if err := rpc.ReloadLangPacks(dir); err != nil {
			slog.Warn("reload langpacks", "err", err)
			continue
		}
		slog.Info("langpacks reloaded", "dir", dir)
	}
}

// main func
func main() {
	env, err := readEnv(".env")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Error("read .env", "err", err)
		os.Exit(1)
	}

	//os.Getenv
	get := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}

	host := get("HOST_IP", "127.0.0.1") //如果没用则127.0.0.1
	bindHost := get("BIND_IP", host)    //监听绑定地址；云主机NAT场景 HOST_IP 填公网IP 时 BIND_IP 设 0.0.0.0
	tcpPort := get("TCP_PORT", "9442")
	wssPort := get("WSS_PORT", "8080")
	testMode := get("TEST_MODE", "false") //默认不开启测试
	mePrefix := get("ME_PREFIX", "https://mepage.tv11.us/")
	invitePrefix := get("LINK", "https://mepage.tv11.us/")
	defaultCountryCode := get("DEFAULT_COUNTRY_CODE", "US") //兜底
	mapboxToken := get("MAPBOX_TOKEN", "")

	//数据库配置
	mysqlPort, _ := strconv.Atoi(get("MYSQL_PORT", "3306"))
	redisPort, _ := strconv.Atoi(get("REDIS_PORT", "6379"))
	redisDB, _ := strconv.Atoi(get("REDIS_DB", "0"))
	getInt := func(k string, def int) int {
		v, err := strconv.Atoi(get(k, strconv.Itoa(def)))
		if err != nil {
			return def
		}
		return v
	}
	//验证常量
	authListLimit := getInt("AUTH_LIST_LIMIT", 200)
	authDefaultTTLDays := getInt("AUTH_DEFAULT_TTL_DAYS", 0)
	authTouchEvery := time.Duration(getInt("AUTH_TOUCH_EVERY_SEC", 60)) * time.Second
	authFreshResetWindow := time.Duration(getInt("AUTH_FRESH_RESET_WINDOW_HOURS", 24)) * time.Hour
	authTTLSweep := time.Duration(getInt("AUTH_TTL_SWEEP_SEC", 3600)) * time.Second
	authRevokedKeyGraceDays := getInt("AUTH_REVOKED_KEY_GRACE_DAYS", 0)
	//ip地理位置
	geoipDB := get("GEOIP_DB", "")

	//fix: 日志级别，debug 才看得到连接/rpc 细节
	level := slog.LevelInfo
	switch strings.ToLower(get("LOG_LEVEL", "info")) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	//加载pem文件
	kr, err := mtp.LoadKeyring("server.key.pem")
	if err != nil {
		slog.Error("load keyring", "err", err) //如果有错误
		os.Exit(1)                             //立刻终止
	}

	//连接数据库
	store, err := database.Open(database.Config{
		MySQLHost: get("MYSQL_HOST", "127.0.0.1"), MySQLPort: mysqlPort,
		MySQLUser: get("MYSQL_USER", "root"), MySQLPassword: get("MYSQL_PASSWORD", ""),
		MySQLDatabase: get("MYSQL_DATABASE", "baigram"),
		RedisHost:     get("REDIS_HOST", "127.0.0.1"), RedisPort: redisPort,
		RedisPassword: get("REDIS_PASSWORD", ""), RedisDB: redisDB,
		SendCodeCooldown:  time.Duration(getInt("SENDCODE_COOLDOWN_SEC", 60)) * time.Second,
		MaxSendCodePerIP:  getInt("MAX_SENDCODE_PER_IP", 7),
		MaxSendCodeGlobal: getInt("MAX_SENDCODE_GLOBAL", 0),
		MaxOpenConns:      getInt("MYSQL_MAX_OPEN_CONNS", 50),
		MaxIdleConns:      getInt("MYSQL_MAX_IDLE_CONNS", 16),
	})
	if err != nil {
		slog.Error("database connect", "err", err)
		os.Exit(1)
	}
	defer store.Close()
	slog.Info("database connected")

	emailDelivery, err := rpc.NewManagedEmailDelivery(get, store.OTPWebhook)
	if err != nil {
		slog.Error("email delivery configuration", "err", err)
		os.Exit(1)
	}

	mediaDir := get("MEDIA_DIR", "data/media")
	driver := strings.ToLower(get("STORAGE_DRIVER", ""))
	if driver == "" {
		if get("MINIO_ENDPOINT", "") != "" {
			driver = "s3"
		} else {
			driver = "local"
		}
	}
	cacheMB, _ := strconv.Atoi(get("BLOB_CACHE_MB", "64"))
	ms, err := media.New(media.Config{
		MediaDir:  mediaDir,
		UploadDir: get("UPLOAD_DIR", "data/uploads"),
		Driver:    driver,
		CacheMB:   cacheMB,
		S3: media.S3Config{
			Endpoint:  get("MINIO_ENDPOINT", ""),
			AccessKey: get("MINIO_ACCESS_KEY", ""),
			SecretKey: get("MINIO_SECRET_KEY", ""),
			Bucket:    get("MINIO_BUCKET", "baigram"),
			Region:    get("MINIO_REGION", ""),
			UseSSL:    get("MINIO_USE_SSL", "false") == "true" || get("MINIO_USE_SSL", "false") == "1",
		},
	})
	if err != nil {
		slog.Error("media store", "err", err)
		os.Exit(1)
	}
	minFreeBytes := int64(getInt("MEDIA_MIN_FREE_MB", 512)) << 20
	guardDir := mediaDir
	if driver != "local" {
		guardDir = get("UPLOAD_DIR", "data/uploads")
	}
	guards := make([]media.SpaceGuard, 0, 2)
	if guard, err := media.NewLocalSpaceGuard(guardDir, minFreeBytes); err == nil {
		guards = append(guards, guard)
		slog.Info("media: local space guard enabled", "dir", guardDir, "min_free_mb", minFreeBytes>>20)
	} else {
		slog.Warn("media: local space guard disabled", "err", err)
	}
	if budgetBytes := int64(getInt("MEDIA_MAX_TOTAL_BYTES", 0)); budgetBytes > 0 {
		guards = append(guards, media.NewBudgetGuard(func(ctx context.Context) (int64, error) {
			return store.MediaUsageBytes(ctx)
		}, budgetBytes))
		slog.Info("media: storage budget enabled", "max_bytes", budgetBytes)
	}
	if len(guards) > 0 {
		ms.SetSpaceGuard(media.NewMultiSpaceGuard(guards...))
	}
	slog.Info("media storage ready", "driver", driver, "dir", mediaDir, "cache_mb", cacheMB)
	media.SetMapTileConfig(get("MAPBOX_TOKEN", ""), get("MAPTILE_CACHE_DIR", "data/maptiles")) //位置消息地图缩略图

	relayEnabled := get("CALL_RELAY_ENABLE", "true") != "false" && get("CALL_RELAY_ENABLE", "true") != "0"
	callRingTimeout := time.Duration(getInt("CALL_RING_TIMEOUT_SEC", 90)) * time.Second
	callTombstoneTTL := time.Duration(getInt("CALL_TOMBSTONE_TTL_SEC", 60)) * time.Second
	callMaxActivePerUser := getInt("CALL_MAX_ACTIVE_PER_USER", 4)
	callRegistryMaxEntries := getInt("CALL_REGISTRY_MAX_ENTRIES", 10000)
	callSignalingMaxBytes := getInt("CALL_SIGNALING_MAX_BYTES", 65536)
	callSignalingRate := getInt("CALL_SIGNALING_RATE", 50)
	callSignalingBytesRate := getInt("CALL_SIGNALING_BYTES_PER_SEC", 512*1024)
	callMaxDuration := time.Duration(getInt("CALL_MAX_DURATION_SEC", 6*3600)) * time.Second
	callForceRelay := get("CALL_FORCE_RELAY", "false") == "true" || get("CALL_FORCE_RELAY", "false") == "1"
	var phoneOpts []phone.ServiceOption
	if relayEnabled {
		relay, err := phone.NewRelay(phone.RelayConfig{
			ListenPort:         getInt("CALL_RELAY_UDP_PORT", 12400),
			PublicIP:           get("CALL_RELAY_PUBLIC_IP", host),
			Secret:             get("CALL_RELAY_SECRET", ""),
			MinRelayPort:       getInt("CALL_RELAY_MIN_PORT", 12500),
			MaxRelayPort:       getInt("CALL_RELAY_MAX_PORT", 12999),
			CredentialLifetime: time.Duration(getInt("CALL_RELAY_CREDENTIAL_TTL_SEC", 6*3600)) * time.Second,
			MaxAllocations:     getInt("CALL_RELAY_MAX_ALLOCATIONS", 2),
		})
		if err != nil {
			slog.Error("relay init", "err", err)
			os.Exit(1)
		}
		phoneOpts = append(phoneOpts, phone.UseRelay(relay))
	}
	compat := clientcompat.NewDefaultEngine()
	dispatcher := rpc.NewDispatcher(nil)
	dispatcher.SetEmailDelivery(emailDelivery)
	//sms log
	if get("LOCAL_TEST_SMS_LOG", "false") == "true" {
		if !net.ParseIP(bindHost).IsLoopback() {
			slog.Error("LOCAL_TEST_SMS_LOG requires a loopback BIND_IP")
			os.Exit(1)
		}
		dispatcher.SetLocalTestSMSLog(true)
		slog.Warn("local test SMS logging enabled, SMS is not sent")
	}
	dispatcher.SetCompat(compat)
	dispatcher.SetStore(store)
	dispatcher.SetPhoneService(phone.NewCallService(phone.Config{
		RingWindow:        callRingTimeout,
		TombstoneLife:     callTombstoneTTL,
		CallDurationLimit: callMaxDuration,
		UserCallLimit:     callMaxActivePerUser,
		RegistryCapacity:  callRegistryMaxEntries,
		SignalRateLimit:   callSignalingRate,
		SignalByteLimit:   callSignalingBytesRate,
	}, phoneOpts...))
	dispatcher.SetCallForceRelay(callForceRelay)
	dispatcher.SetCallSignalingMaxBytes(callSignalingMaxBytes)
	//新增auth相关
	dispatcher.SetAuthorizationLimits(authListLimit, authDefaultTTLDays, authTouchEvery, authFreshResetWindow)
	var geoDB *geoip.Multi
	if geoipDB != "" {
		paths := make([]string, 0, 2)
		for _, p := range strings.Split(geoipDB, ",") {
			if p = strings.TrimSpace(p); p != "" {
				paths = append(paths, p)
			}
		}
		if resolver, err := geoip.OpenAll(paths); err == nil {
			geoDB = resolver
			dispatcher.SetGeoResolver(resolver)
			slog.Info("geoip: mmdb loaded", "paths", paths)
		} else {
			slog.Warn("geoip: open mmdb", "err", err)
		}
	}
	dispatcher.SetMedia(ms)
	officialCtx, cancelOfficial := context.WithTimeout(context.Background(), 15*time.Second)
	if err := dispatcher.SeedOfficialAccount(officialCtx, get("OFFICIAL_AVATAR", "view/baigram.png")); err != nil {
		slog.Warn("official account seed", "err", err)
	} else {
		slog.Info("official account ready", "user_id", rpc.OfficialUserID)
	}
	cancelOfficial()
	rpc.SetBotPrivacyPolicyURL(get("TPA", ""))
	//场馆机器人
	venueBotCtx, cancelVenueBot := context.WithTimeout(context.Background(), 15*time.Second)
	if err := dispatcher.SeedVenueBotAccount(venueBotCtx, get("VENUE_BOT_AVATAR", "view/foursquare.jpg")); err != nil {
		slog.Warn("venue bot seed", "err", err) //播种
	} else {
		slog.Info("venue bot ready", "user_id", rpc.VenueBotUserID)
	}
	cancelVenueBot()
	ffmpegPath := get("FFMPEG_PATH", "")
	if thumbnailer, err := media.NewFFmpegThumbnailer(ffmpegPath, 0, 2); err == nil {
		dispatcher.SetThumbnailer(thumbnailer)
		slog.Info("media: video thumbnails enabled")
	} else {
		slog.Info("media: video thumbnails disabled", "err", err)
	}
	if gifTranscoder, err := media.NewFFmpegGIFTranscoderAt(ffmpegPath); err == nil {
		dispatcher.SetGIFTranscoder(gifTranscoder)
		slog.Info("media: gif transcode enabled")
	} else {
		slog.Info("media: gif transcode disabled", "err", err)
	}
	dispatcher.SetGroupCallConfig(
		getInt("GROUPCALL_MAX_PARTICIPANTS", 200),
		get("RTMP_INGEST_URL", ""),
		getInt("GROUP_CALL_STREAM_DCID", 0),
	)
	if sfuPort := getInt("SFU_UDP_PORT", 0); sfuPort > 0 {
		sfuSvc, err := sfu.NewPion(sfu.PionConfig{
			UDPPort:     sfuPort,
			AdvertiseIP: get("SFU_ADVERTISE_IP", host),
			Logger:      slog.Default().With("component", "sfu"),
			Touch: func(callID, userID int64) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_, _, _ = store.TouchParticipant(ctx, callID, userID, int(time.Now().Unix()))
			},
		})
		if err != nil {
			slog.Error("sfu init", "err", err)
		} else {
			dispatcher.SetSFU(sfuSvc)
			slog.Info("sfu enabled", "udp_port", sfuPort)
		}
	}
	if rtmpAddr := get("RTMP_LISTEN_ADDR", ""); rtmpAddr != "" {
		liveSrv := livestream.NewService(livestream.Config{
			ListenAddr:  rtmpAddr,
			FFmpegPath:  ffmpegPath,
			WorkDir:     get("RTMP_WORK_DIR", ""),
			SegmentKeep: getInt("RTMP_SEGMENT_KEEP", 32),
		}, dispatcher, slog.Default().With("component", "livestream"))
		if err := liveSrv.Start(); err != nil {
			slog.Error("livestream init", "err", err)
		} else {
			dispatcher.SetLiveStreams(liveSrv)
			defer liveSrv.Close()
		}
	}
	dispatcher.SetAPIAppStore(store)
	slog.Info("auth api validation: database app list")
	//load countries
	if err := rpc.LoadCountries("data/countries.json"); err != nil {
		slog.Warn("load countries", "err", err) //没有也不能崩溃，继续启动
	}
	if err := rpc.LoadTimezones("data/timezones.json"); err != nil {
		slog.Warn("load timezones", "err", err)
	}
	if err := rpc.LoadPeerColors("data/peer_colors.json"); err != nil {
		slog.Warn("load peer colors", "err", err)
	}
	if err := rpc.LoadLangPacks(get("LANGPACK_DIR", "data/langs")); err != nil {
		slog.Warn("load langpacks", "err", err)
	}
	if err := rpc.LoadEmojiSets(get("EMOJI_DIR", "data/emoji")); err != nil {
		slog.Warn("load emoji sets", "err", err)
	}
	if err := rpc.LoadDiceSets(get("DICE_DIR", "data/dice-fetch")); err != nil {
		slog.Warn("load dice sets", "err", err)
	}
	wallpapersDir := get("WALLPAPERS_DIR", "data/wallps")
	if err := rpc.LoadWallPapers(wallpapersDir); err != nil {
		slog.Warn("load wallpapers", "err", err)
	}
	if err := rpc.LoadThemes(get("THEMES_DIR", "data/tms")); err != nil {
		slog.Warn("load themes", "err", err)
	}
	go watchLangPacks(get("LANGPACK_DIR", "data/langs"))
	rpc.SetTranslateKey(get("TRANSLATE_API_KEY", ""))
	rpc.SetTranslateEnabled(get("TRANSLATE_ENABLED", "true") != "false")
	rpc.SetMapboxTokens(map[string]string{ //每个入口单独配置的mapbox public token
		"maps":  get("MAPBOX_TOKEN_MAPS", ""),
		"geo":   get("MAPBOX_TOKEN_GEO", ""),
		"bmaps": get("MAPBOX_TOKEN_BMAPS", ""),
		"bgeo":  get("MAPBOX_TOKEN_BGEO", ""),
	})
	rpc.SetMapboxToken(mapboxToken)                                 //注入mapbox public token
	rpc.SetUploadQuotaBytes(int64(getInt("UPLOAD_QUOTA_BYTES", 0))) //上传限流
	rpc.SetUploadInflightLimits(
		int64(getInt("UPLOAD_INFLIGHT_MAX_BYTES", 2<<30)),
		getInt("UPLOAD_INFLIGHT_MAX_PARTS", 8192),
		getInt("UPLOAD_INFLIGHT_MAX_FILES", 16), //预设数值
	)
	rpc.SetFileReferenceSecret([]byte(get("MEDIA_REF_SECRET", "")))
	rpc.InitAnonAppConfig() //从生成的Go代码构建anon appconfig
	tcpNum, _ := strconv.Atoi(tcpPort)
	rpc.SetConfigOverride(host, tcpNum, testMode == "true" || testMode == "1")
	rpc.SetMePrefix(mePrefix)
	rpc.SetInvitePrefix(invitePrefix)
	rpc.SetLinkBase(invitePrefix)
	if !rpc.SetDefaultCountryCode(defaultCountryCode) {
		slog.Warn("invalid DEFAULT_COUNTRY_CODE, using US", "value", defaultCountryCode)
		rpc.SetDefaultCountryCode("US")
	}
	cfg := gateway.Config{
		TCPAddr:                 net.JoinHostPort(bindHost, tcpPort),
		WSSAddr:                 net.JoinHostPort(bindHost, wssPort),
		MetricsAddr:             get("METRICS_ADDR", ""),
		WSOrigins:               splitCSV(get("WS_ORIGINS", "")),
		WSAllowAllOrigins:       get("WS_ALLOW_ALL_ORIGINS", "false") == "true" || get("WS_ALLOW_ALL_ORIGINS", "false") == "1",
		TrustProxy:              get("TRUST_PROXY", "false") == "true" || get("TRUST_PROXY", "false") == "1",
		TLSCertFile:             get("TLS_CERT_FILE", ""),
		TLSKeyFile:              get("TLS_KEY_FILE", ""),
		RPC:                     dispatcher,
		Compat:                  compat,
		Redis:                   store.Redis,
		RedisLimitPrefix:        get("LIMIT_KEY_PREFIX", "baigram:limit"),
		MaxConnsPerIP:           getInt("MAX_CONNS_PER_IP", 4096),
		MaxTotalConns:           getInt("MAX_TOTAL_CONNS", 200000),
		MaxConcurrentHandshakes: getInt("MAX_CONCURRENT_HANDSHAKES", 256), //max concu 限流
	}

	s := gateway.New(cfg, kr)
	s.Metrics().Extra = dispatcher.WriteMediaMetrics
	dispatcher.SetSessions(s.SessionManager())
	dispatcher.SetPusher(s.PushToUser)
	dispatcher.SetAsyncPush(get("ASYNC_PUSH", "true") != "false")
	dispatcher.SetKeyPusher(s.PushToUserKeys)
	dispatcher.SetSessionPusher(s.PushToSession)
	dispatcher.SetSessionExcluder(s.PushToUserExceptSession)
	dispatcher.SetSessionPusherAny(s.PushToSessionKey)
	dispatcher.SetSessionUserBinder(s.BindSessionUser)
	dispatcher.SetOnlineUsers(s.OnlineUserIDsForCandidates)
	dispatcher.SetLiveConn(s.HasUserConn)
	dispatcher.SetConnCloser(s.CloseConnsForKeyIDs)
	s.SetPresenceHooks(dispatcher.UserConnected, dispatcher.SessionOffline)
	s.SessionManager().SetPersister(func(k *mtp.AuthKeyInfo) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		//temp key 必须有绝对过期时间, 否则会变成永久行
		//匿名 perm key 也给它一个过期时间, 登录成功后 bindSessionUser 会以
		//expires_at=0 重新保存使其永久化, 避免握手产生的匿名 key 无限堆积。
		expiresAt := k.ExpiresAt
		if expiresAt <= 0 {
			if k.AuthKeyType == mtp.AuthKeyTypePerm {
				expiresAt = time.Now().Add(48 * time.Hour).Unix()
			} else {
				expiresAt = time.Now().Add(24 * time.Hour).Unix()
			}
		}
		if err := store.SaveAuthKey(ctx, k.AuthKeyIDHex(), k.AuthKey, 0,
			k.AuthKeyType, k.ServerSalt, int(k.ExpiresIn), expiresAt); err != nil {
			slog.Warn("persist temp auth key", "id", k.AuthKeyIDHex(), "err", err)
			return err
		}
		return nil
	})

	//回填可能扫全表
	backfillCtx, cancelBackfill := context.WithTimeout(context.Background(), 2*time.Minute)
	backfilled, backfillErr := store.BackfillAuthorizations(backfillCtx)
	cancelBackfill()
	if backfillErr != nil {
		slog.Error("auth: backfill authorizations", "err", backfillErr)
		os.Exit(1)
	}
	slog.Info("auth: authorizations backfilled", "inserted", backfilled)

	authCtx, cancelAuth := context.WithTimeout(context.Background(), 10*time.Second)
	if err := dispatcher.LoadAuthorizations(authCtx); err != nil {
		cancelAuth()
		slog.Error("auth: load authorizations", "err", err)
		os.Exit(1)
	}
	cancelAuth()

	pruneCtx, cancelPrune := context.WithTimeout(context.Background(), 10*time.Second)
	if pruned, err := store.PruneStaleAuthArtifacts(pruneCtx); err != nil {
		slog.Warn("auth: prune stale keys", "err", err)
	} else if pruned > 0 {
		slog.Info("auth: pruned stale keys", "count", pruned)
	}
	cancelPrune()

	loadCtx, cancelLoad := context.WithTimeout(context.Background(), 10*time.Second)
	records, loadErr := store.LoadAuthKeyRecords(loadCtx)
	tempRecords, tempErr := store.LoadTempAuthKeyRecords(loadCtx, time.Now().Unix())
	cancelLoad()
	if tempErr != nil {
		slog.Warn("load temp auth keys", "err", tempErr)
	}
	if loadErr != nil {
		slog.Error("load auth keys", "err", loadErr)
		os.Exit(1)
	}
	{
		loaded := 0
		for _, r := range append(records, tempRecords...) {
			_, err := s.RegisterStoredAuthKey(mtp.StoredAuthKey{
				AuthKeyIDHex: r.AuthKeyIDHex, AuthKey: r.AuthKey, UserID: r.UserID,
				KeyType: r.KeyType, ServerSalt: r.ServerSalt, ExpiresIn: r.ExpiresIn,
				ExpiresAt: r.ExpiresAt, CreatedAt: r.CreatedAt,
			})
			if err != nil {
				slog.Warn("restore auth key", "id", r.AuthKeyIDHex, "err", err)
				continue
			}
			loaded++
		}
		slog.Info("auth keys restored", "loaded", loaded, "total", len(records)+len(tempRecords))
	}
	dispatcher.LoadTempBindings(context.Background())
	dispatcher.ApplyTempBindings()

	if err := s.Start(); err != nil {
		slog.Error("gateway start", "err", err)
		os.Exit(1)
	}

	//打印日志
	slog.Info("baigram listening", "tcp", cfg.TCPAddr, "wss", cfg.WSSAddr, "test", testMode)

	scheduledCtx, scheduledCancel := context.WithCancel(context.Background())
	go dispatcher.RunScheduled(scheduledCtx)

	var adminHTTP *http.Server
	if adminAddr := get("ADMIN_ADDR", ""); adminAddr != "" {
		adminUser := get("ADMIN_USERNAME", "")
		adminPass := get("ADMIN_PASSWORD", "")
		if adminUser == "" || adminPass == "" {
			slog.Warn("admin server disabled: ADMIN_USERNAME/ADMIN_PASSWORD missing")
		} else {
			adminSrv, err := admin.New(admin.Config{
				Addr:             adminAddr,
				Username:         adminUser,
				Password:         adminPass,
				WebDir:           get("ADMIN_WEB_DIR", "admin/vue/dist"),
				WallpapersDir:    wallpapersDir,
				ReloadWallPapers: func() error { return rpc.LoadWallPapers(wallpapersDir) },
				DB:               store.DB,
				Data:             store, //data是store层
				Revoker:          dispatcher,
			})
			if err != nil {
				slog.Error("admin server", "err", err)
				os.Exit(1)
			}
			bootCtx, bootCancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := adminSrv.Bootstrap(bootCtx); err != nil {
				slog.Warn("admin bootstrap", "err", err)
			}
			bootCancel()
			adminHTTP = &http.Server{
				Addr:              adminAddr,
				Handler:           adminSrv.Handler(),
				ReadHeaderTimeout: 5 * time.Second,
			}
			go func() {
				slog.Info("admin listening", "addr", adminAddr, "url", "http://"+adminAddr+"/admin/")
				if err := adminHTTP.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					slog.Error("admin serve", "err", err)
				}
			}()
		}
	}

	janitorCtx, janitorCancel := context.WithCancel(context.Background())
	defer janitorCancel()
	dispatcher.StartPresenceWorkers(janitorCtx)
	go dispatcher.RunPhoneExpiry(janitorCtx)
	go dispatcher.RunGroupCallSweeper(janitorCtx, 10*time.Second, 45*time.Second)
	go dispatcher.RunExpiredMessageSweeper(janitorCtx)
	go store.RunBasicGroupReadEventSweeper(janitorCtx)
	go func() {
		t := time.NewTicker(5 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-janitorCtx.Done():
				return
			case <-t.C:
				if n := s.SessionManager().ExpireTempKeys(); n > 0 {
					slog.Debug("sessions: expired temp keys", "count", n)
				}
				dispatcher.PruneTempBindings()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if n, err := store.DeleteExpiredAuthKeys(ctx, time.Now().Unix()); err == nil && n > 0 {
					slog.Debug("auth keys: deleted expired", "count", n)
				}
				if n, err := store.DeleteExpiredTempBindings(ctx, time.Now().Unix()); err == nil && n > 0 {
					slog.Debug("temp bindings: deleted expired", "count", n)
				}
				if uploads, err := store.ExpireUploads(ctx, time.Now().Add(-24*time.Hour)); err == nil {
					for _, u := range uploads {
						if err := ms.RemoveUpload(u.OwnerID, u.ClientID); err != nil {
							slog.Warn("media: remove upload", "owner", u.OwnerID, "client", u.ClientID, "err", err)
						}
					}
				} else {
					slog.Warn("media: expire uploads", "err", err)
				}
				if n, err := store.DeleteExpiredUploadParts(ctx, time.Now().Add(-24*time.Hour), 1000); err == nil && n > 0 {
					slog.Debug("upload parts: deleted expired", "count", n)
				}
				if photos, err := store.ExpirePhotos(ctx, time.Now().Add(-30*24*time.Hour)); err == nil {
					for _, p := range photos {
						ms.DeletePhoto(p.ID, p.Sizes)
					}
				} else {
					slog.Warn("media: expire photos", "err", err)
				}
				if photos, removed, err := store.CleanupOldWebPreviews(ctx, time.Now(), 100); err == nil {
					for _, p := range photos {
						ms.DeletePhoto(p.ID, p.Sizes)
					}
					if len(photos) > 0 || removed > 0 {
						slog.Debug("web previews: cleaned old cache and photos", "cache", removed, "photos", len(photos))
					}
				} else {
					slog.Warn("cleanup old cache and photos", "err", err)
				}
				if n, err := store.DeleteExpiredAlbumReservations(ctx, time.Now().Add(-24*time.Hour), 1000); err == nil && n > 0 {
					slog.Debug("album reservations: deleted expired", "count", n)
				}
				if n, err := store.DeleteExpiredAuthDeliveryReports(ctx, time.Now().Add(-database.AuthDeliveryReportRetention)); err != nil {
					slog.Warn("auth: delete expired delivery reports", "err", err)
				} else if n > 0 {
					slog.Debug("auth: deleted expired delivery reports", "count", n)
				}
				if n, err := store.DeleteOldUploadReceipts(ctx, time.Now().Add(-7*24*time.Hour), 500); err == nil && n > 0 {
					slog.Debug("upload receipts: deleted old", "count", n)
				}
				if docs, err := store.DeleteOrphanDocuments(ctx, time.Now().Add(-24*time.Hour), 100); err == nil {
					for _, doc := range docs {
						_ = store.DeleteFileBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
						_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
						_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d:fast", doc.ID))
						for _, thumb := range doc.Thumbs {
							_ = store.DeleteFileBlob(ctx, fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
							_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
						}
					}
				} else {
					slog.Warn("media: orphan documents", "err", err)
				}
				if photos, err := store.DeleteOrphanPhotos(ctx, time.Now().Add(-24*time.Hour), 100); err == nil {
					for _, p := range photos {
						ms.DeletePhoto(p.ID, p.Sizes)
					}
				} else {
					slog.Warn("media: orphan photos", "err", err)
				}
				if n, err := store.DeleteOrphanContactCards(ctx, time.Now().Add(-24*time.Hour), 200); err == nil && n > 0 {
					slog.Debug("media: orphan contact cards", "count", n)
				} else if err != nil {
					slog.Warn("media: orphan contact cards", "err", err)
				}
				if n, err := store.DeleteOrphanDiceMedia(ctx, time.Now().Add(-24*time.Hour), 200); err == nil && n > 0 {
					slog.Debug("media: orphan dice media", "count", n)
				} else if err != nil {
					slog.Warn("media: orphan dice media", "err", err)
				}
				//用独立的短超时
				if n, err := func() (int64, error) {
					gctx, gcancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer gcancel()
					return store.DeleteOrphanGeoPoints(gctx, time.Now().Add(-24*time.Hour), 1000)
				}(); err == nil && n > 0 {
					slog.Debug("media: orphan geo points", "count", n)
				} else if err != nil {
					slog.Warn("media: orphan geo points", "err", err)
				}
				if n, err := func() (int64, error) {
					vctx, vcancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer vcancel()
					return store.DeleteOrphanVenues(vctx, time.Now().Add(-24*time.Hour), 1000)
				}(); err == nil && n > 0 {
					slog.Debug("media: orphan venues", "count", n)
				} else if err != nil {
					slog.Warn("media: orphan venues", "err", err)
				}
				cancel()
			}
		}
	}()

	if authTTLSweep > 0 {
		go func() {
			t := time.NewTicker(authTTLSweep)
			defer t.Stop()
			for {
				select {
				case <-janitorCtx.Done():
					return
				case <-t.C:
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					if n, err := dispatcher.SweepAuthorizations(ctx); err != nil {
						slog.Warn("auth: sweep authorizations", "err", err)
					} else if n > 0 {
						slog.Info("auth: expired authorizations", "count", n)
					}
					cancel()
				}
			}
		}()
	}

	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-janitorCtx.Done():
				return
			case <-t.C:
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if n, err := store.ConfirmStaleAuthorizations(ctx,
					time.Now().Add(-rpc.AuthorizationAutoConfirmPeriod)); err != nil {
					slog.Warn("auth: autoconfirm", "err", err)
				} else if n > 0 {
					slog.Info("auth: autoconfirmed stale sessions", "count", n)
				}
				cancel()
			}
		}
	}()

	//撤销key宽限清理独立于ttl开关
	if authRevokedKeyGraceDays > 0 {
		go func() {
			t := time.NewTicker(time.Hour)
			defer t.Stop()
			for {
				select {
				case <-janitorCtx.Done():
					return
				case <-t.C:
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					if n, err := store.DeleteRevokedAuthKeys(ctx, authRevokedKeyGraceDays); err != nil {
						slog.Warn("auth: delete revoked keys", "err", err)
					} else if n > 0 {
						slog.Info("auth: deleted revoked keys", "count", n)
					}
					cancel()
				}
			}
		}()
	}

	stop := make(chan os.Signal, 1) //关闭信号
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) //timeout
	defer cancel()
	scheduledCancel()
	if adminHTTP != nil {
		if err := adminHTTP.Shutdown(ctx); err != nil {
			slog.Warn("admin shutdown", "err", err)
		}
	}
	if err := s.Shutdown(ctx); err != nil {
		slog.Error("bye", "err", err) //关闭打印日志
	}
	janitorCancel()
	dispatcher.Close()
	if geoDB != nil {
		if err := geoDB.Close(); err != nil {
			slog.Warn("geoip close", "err", err)
		}
	}
}
