package rpc

import (
	"context"
	"errors"
	"hash/fnv"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/media"
)

// upload.getWebFile：目前唯一的真实数据源是位置消息的地图缩略图
// （inputWebFileGeoPointLocation），TDesktop / Android 渲染位置消息时都会调用它。
// 图片由 media.GeoMapTile 提供：配置了 Mapbox token 时是真实静态地图（落盘缓存保证
// 分片字节一致），否则是确定性合成的占位地图。access_hash 是发送消息时随机生成的，
// 地图缩略图没有机密性，因此不做校验。URL 形式（inputWebFileLocation）没有已注册的
// 文档来源，显式拒绝，避免变成开放代理。
func registerUploadWebFileHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymUploadGetWebFile, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UploadGetWebFileRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		if req.Offset < 0 {
			return nil, authErr(400, "OFFSET_INVALID")
		}
		if req.Limit <= 0 {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		limit := req.Limit
		if limit > maxPartBytes {
			limit = maxPartBytes
		}
		loc, ok := req.Location.(*tg.InputWebFileGeoPointLocation)
		if !ok {
			return nil, authErr(400, "LOCATION_INVALID")
		}
		point, ok := loc.GeoPoint.(*tg.InputGeoPoint)
		if !ok || point == nil || !validGeoCoord(point.Lat, 90) || !validGeoCoord(point.Long, 180) {
			return nil, authErr(400, "LOCATION_INVALID")
		}
		// 按用户 + 全站限速：分片下载每张图只需少量请求，限速防止刷图耗尽渲染槽位/上游配额。
		if err := d.allowWebFileRate(ctx, d.store, viewerID); err != nil {
			return nil, err
		}
		full, mime, err := media.GeoMapTile(ctx, viewerID, point.Lat, point.Long, loc.W, loc.H, loc.Zoom, loc.Scale)
		if err != nil {
			if errors.Is(err, media.ErrMapTileBusy) {
				// 渲染槽位繁忙：快速要求客户端重试，不长时间占用 RPC worker。
				return nil, authErr(420, "FLOOD_WAIT_1")
			}
			if ctx.Err() != nil {
				return nil, authErr(500, "INTERNAL")
			}
			return nil, authErr(400, "LOCATION_INVALID")
		}
		if len(full) == 0 {
			return nil, authErr(400, "LOCATION_INVALID")
		}
		fileType := webFileStorageType(mime)
		// Mtime 由内容派生而非 time.Now()：同一内容（全部分片）返回稳定 mtime，
		// 与仓库其他文件源约定一致，客户端本地缓存可以正确命中/失效。
		mtime := webFileMtime(full)
		if req.Offset >= len(full) {
			return &tg.UploadWebFile{
				Size:     len(full),
				MimeType: mime,
				FileType: fileType,
				Mtime:    mtime,
				Bytes:    []byte{},
			}, nil
		}
		end := req.Offset + limit
		if end > len(full) {
			end = len(full)
		}
		return &tg.UploadWebFile{
			Size:     len(full),
			MimeType: mime,
			FileType: fileType,
			Mtime:    mtime,
			Bytes:    append([]byte(nil), full[req.Offset:end]...),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getWebFile", "err", err)
	}
}

// webFileMtime 从内容哈希派生稳定的 mtime（正 int32 范围内的秒级时间戳样式）。
func webFileMtime(data []byte) int {
	h := fnv.New32a()
	_, _ = h.Write(data)
	mtime := int(h.Sum32() & 0x7fffffff)
	if mtime == 0 {
		mtime = 1
	}
	return mtime
}

func webFileStorageType(mime string) tg.StorageFileTypeClass {
	switch mime {
	case "image/jpeg":
		return &tg.StorageFileJpeg{}
	case "image/webp":
		return &tg.StorageFileWebp{}
	default:
		return &tg.StorageFilePng{}
	}
}
