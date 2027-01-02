package rpc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const (
	// OfficialUserID is BaiGram's 777000 service account.
	OfficialUserID    int64 = database.OfficialServiceUserID
	officialPhone           = "42777"
	officialFirstName       = "BaiGram"
	// officialAvatarPhotoID keeps the seeded avatar photo stable across restarts
	officialAvatarPhotoID int64 = 777000
	defaultOfficialAvatar       = "view/baigram.png"
)

// officialDisplayName returns the 777000 account's current display name, used
// in service messages instead of a hard-coded product name. Falls back to the
// seeded default when the account row is missing or has no name.
func officialDisplayName(ctx context.Context, st *database.Store) string {
	if st != nil {
		if u, err := st.GetUserByID(ctx, OfficialUserID); err == nil && u != nil {
			if name := strings.TrimSpace(u.FirstName); name != "" {
				return name
			}
		}
	}
	return officialFirstName
}

// SeedOfficialAccount creates the 777000 account if absent and seeds its avatar
// from avatarPath so clients can render and download it. Idempotent.
func (d *Dispatcher) SeedOfficialAccount(ctx context.Context, avatarPath string) error {
	if d.store == nil {
		return errors.New("rpc: store not configured")
	}
	if d.media == nil {
		return errors.New("rpc: media store not configured")
	}
	if avatarPath == "" {
		avatarPath = defaultOfficialAvatar
	}
	avatar, err := os.ReadFile(avatarPath)
	if err != nil {
		return fmt.Errorf("read official avatar: %w", err)
	}
	if len(avatar) == 0 {
		return errors.New("official avatar is empty")
	}

	st := d.store
	u, err := st.GetUserByID(ctx, OfficialUserID)
	if errors.Is(err, sql.ErrNoRows) {
		var accessHash int64
		accessHash, err = officialRandomInt64()
		if err != nil {
			return err
		}
		// explicit id, don't let auto-increment pick the service account id
		if _, err := st.DB.ExecContext(ctx,
			`INSERT INTO users (id, phone, first_name, access_hash) VALUES (?,?,?,?)`,
			OfficialUserID, officialPhone, officialFirstName, accessHash); err != nil {
			return fmt.Errorf("create official user: %w", err)
		}
		u, err = st.GetUserByID(ctx, OfficialUserID)
	}
	if err != nil {
		return fmt.Errorf("load official user: %w", err)
	}
	if u.Phone != officialPhone {
		// migrate old seed phone 777000 -> 42777
		if _, err := st.DB.ExecContext(ctx, `UPDATE users SET phone=? WHERE id=?`, officialPhone, u.ID); err != nil {
			return fmt.Errorf("update official phone: %w", err)
		}
		u.Phone = officialPhone
	}

	return d.seedAccountAvatar(ctx, st, u, officialAvatarPhotoID, avatar)
}

// seedAccountAvatar 确保服务号以固定 photoID 拥有 avatar 头像（写入 sizes/blob 并设置 profile photo）。
// 幂等：blob 缺失或内容长度变化时重新写入；只接管默认头像，保留手动改过的头像。
func (d *Dispatcher) seedAccountAvatar(ctx context.Context, st *database.Store, u *database.User, photoID int64, avatar []byte) error {
	photo, err := st.GetLivePhoto(ctx, photoID)
	needSeed := false
	switch {
	case errors.Is(err, sql.ErrNoRows):
		needSeed = true
	case err != nil:
		return err
	case photo.OwnerID != u.ID:
		return fmt.Errorf("account avatar photo %d owned by user %d", photoID, photo.OwnerID)
	case photo.Size != int64(len(avatar)):
		needSeed = true
	default:
		// blobs may be missing after switching media dir
		for _, sizeType := range []string{"s", "a", "c"} {
			if _, ok := d.media.ReadPhoto(photoID, sizeType, 0, 1); !ok {
				needSeed = true
				break
			}
		}
	}
	if needSeed {
		sizes, thumb, err := d.media.WritePhoto(ctx, photoID, avatar)
		if err != nil {
			if errors.Is(err, media.ErrStorageFull) {
				return errors.New("media: storage full")
			}
			return err
		}
		sizesJSON, err := json.Marshal(sizes)
		if err != nil {
			return err
		}
		original := sizes[len(sizes)-1]
		accessHash, fileRef, err := officialPhotoSecrets()
		if err != nil {
			return err
		}
		// upsert fixed photo id, rerun won't hit duplicate key
		if _, err := st.DB.ExecContext(ctx,
			`INSERT INTO photos (id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb, deleted_at)
			 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NULL)
			 ON DUPLICATE KEY UPDATE
			   owner_id=VALUES(owner_id), file_id=VALUES(file_id), access_hash=VALUES(access_hash),
			   file_reference=VALUES(file_reference), date=VALUES(date), dc_id=VALUES(dc_id),
			   width=VALUES(width), height=VALUES(height), size=VALUES(size), sizes=VALUES(sizes),
			   thumb=VALUES(thumb), deleted_at=NULL`,
			photoID, u.ID, photoID, accessHash, fileRef, int(time.Now().Unix()), serverDC,
			original.W, original.H, int64(len(avatar)), sizesJSON, thumb); err != nil {
			return fmt.Errorf("seed account avatar: %w", err)
		}
		photo, err = st.GetLivePhoto(ctx, photoID)
		if err != nil {
			return err
		}
	}

	// only take over default avatar, keep manually changed one
	if u.ProfilePhotoID == 0 || u.ProfilePhotoID == photoID {
		if _, err := st.SetProfilePhoto(ctx, u.ID, photoID, photo.AccessHash); err != nil {
			return fmt.Errorf("set account avatar: %w", err)
		}
	}
	d.photos.invalidate(photoID)
	d.userPhotos.invalidate(u.ID)
	return nil
}

func officialRandomInt64() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	v := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
	if v == 0 {
		v = 1
	}
	return v, nil
}

func officialPhotoSecrets() (int64, []byte, error) {
	var buf [24]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, nil, err
	}
	accessHash := int64(binary.LittleEndian.Uint64(buf[:8]) & 0x7fffffffffffffff)
	if accessHash == 0 {
		accessHash = 1
	}
	ref := make([]byte, 16)
	copy(ref, buf[8:])
	return accessHash, ref, nil
}
