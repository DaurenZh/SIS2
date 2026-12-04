// Package service owns metadata rules. Both transports call these same methods.
package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/DaurenZh/SIS2/internal/database"
	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/DaurenZh/SIS2/internal/jobs"
	"github.com/DaurenZh/SIS2/internal/query"
	"github.com/jackc/pgx/v5/pgconn"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type Server struct {
	pb.UnimplementedImageServiceServer
	db              *sql.DB
	replica         *readReplica
	asyncProcessing bool
	imageCache      ImageCache
	cacheStats      cacheCounters
}

// NewPostgresServer opens a bounded pool and applies pending migrations before
// accepting requests. The baseline uses one connection; tests use several to
// verify correctness without relying on serialized access.
func NewPostgresServer(ctx context.Context, cfg database.Config) (*Server, error) {
	db, err := database.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := database.Migrate(ctx, db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate PostgreSQL: %w", err)
	}
	return &Server{db: db}, nil
}

func (s *Server) PoolStats() sql.DBStats { return s.db.Stats() }

func (s *Server) Close() error {
	var cacheErr error
	if s.imageCache != nil {
		cacheErr = s.imageCache.Close()
	}
	if s.replica == nil {
		return errors.Join(cacheErr, s.db.Close())
	}
	s.replica.cancel()
	<-s.replica.done
	return errors.Join(cacheErr, s.replica.db.Close(), s.db.Close())
}

// PruneIdempotency bounds storage. TTL is the replay guarantee, not a promise of
// forever deduplication: after 24 hours callers must reconcile before retrying.
func (s *Server) PruneIdempotency(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, query.PruneIdempotency, time.Now())
	return err
}

// write commits BOTH the business change and its replay response atomically.
// A crash cannot leave a committed image without its idempotency result. There
// is no IN_PROGRESS lease to recover: PostgreSQL rolls back uncommitted transactions.
// Requests with no key execute once per call; clients must not blindly retry them.
func write[T proto.Message](ctx context.Context, s *Server, method, key string, req proto.Message, out T, fn func(*sql.Tx) error) (T, error) {
	var zero T
	fingerprint, err := requestFingerprint(method, req)
	if err != nil {
		return zero, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return zero, dbError(ctx, err)
	}
	defer tx.Rollback()
	if key != "" {
		if len(key) > 200 {
			return zero, status.Error(codes.InvalidArgument, "idempotency key exceeds 200 bytes")
		}
		// SELECT cannot lock an absent replay row. Serialize this key first;
		// other keys can proceed on other connections. The lock is released
		// automatically at transaction end, including cancellation or a crash.
		lockHash := sha256.Sum256([]byte(key))
		lockID := int64(binary.BigEndian.Uint64(lockHash[:8]))
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, lockID); err != nil {
			return zero, dbError(ctx, err)
		}
		replayed, err := readReplay(ctx, tx, key, fingerprint, out)
		if err != nil {
			return zero, err
		}
		if replayed {
			return out, nil
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM idempotency WHERE key=$1`, key); err != nil {
			return zero, dbError(ctx, err)
		}
	}
	if err = fn(tx); err != nil {
		return zero, dbError(ctx, err)
	}
	if key != "" {
		response, err := proto.Marshal(out)
		if err != nil {
			return zero, status.Error(codes.Internal, "encode saved response")
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO idempotency(key,fingerprint,response,expires_at) VALUES ($1, $2, $3, $4)`, key, fingerprint[:], response, time.Now().Add(24*time.Hour)); err != nil {
			return zero, dbError(ctx, err)
		}
	}
	if err = tx.Commit(); err != nil {
		return zero, dbError(ctx, err)
	}
	// Mutations that target an existing image carry its ID in the request.
	// Invalidate after commit so new fills read the committed image state.
	if image, ok := req.(interface{ GetImageId() string }); ok {
		s.InvalidateImageCache(ctx, image.GetImageId())
	}
	return out, nil
}

// ReplayCreateImage lets multipart uploads check a validated request before
// touching object storage. It is a lookup, not a reservation: concurrent fresh
// uploads can still write the same deterministic object key before SQL dedupes.
func (s *Server) ReplayCreateImage(ctx context.Context, req *pb.CreateImageRequest) (*pb.CreateImageResponse, bool, error) {
	fingerprint, err := requestFingerprint("CreateImage", req)
	if err != nil {
		return nil, false, err
	}
	out := &pb.CreateImageResponse{}
	found, err := readReplay(ctx, s.db, req.IdempotencyKey, fingerprint, out)
	return out, found, err
}
func requestFingerprint(method string, req proto.Message) ([32]byte, error) {
	canonical := proto.Clone(req)
	if r, ok := canonical.(*pb.CreateImageRequest); ok {
		r.ResponseDelayMs = 0
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(canonical)
	if err != nil {
		return [32]byte{}, status.Error(codes.Internal, "fingerprint request")
	}
	return sha256.Sum256(append([]byte(method+"\x00"), data...)), nil
}

type replayReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readReplay(ctx context.Context, db replayReader, key string, fingerprint [32]byte, out proto.Message) (bool, error) {
	var storedHash, response []byte
	var expiry time.Time
	err := db.QueryRowContext(ctx, `SELECT fingerprint, response, expires_at FROM idempotency WHERE key=$1`, key).Scan(&storedHash, &response, &expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, dbError(ctx, err)
	}
	if !expiry.After(time.Now()) {
		return false, nil
	}
	if string(storedHash) != string(fingerprint[:]) {
		return false, status.Error(codes.InvalidArgument, "idempotency key reused with different method or payload")
	}
	if err := proto.Unmarshal(response, out); err != nil {
		return false, status.Error(codes.Internal, "decode saved response")
	}
	return true, nil
}

func dbError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		return status.Error(codes.NotFound, "record not found")
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return status.Error(codes.AlreadyExists, "record already exists")
		case "23503":
			return status.Error(codes.FailedPrecondition, "referenced record does not exist")
		case "23514", "22001", "22P02":
			return status.Error(codes.InvalidArgument, "invalid metadata value")
		case "40001", "40P01", "55P03":
			// The shared client can retry the whole RPC when it is safe.
			return status.Error(codes.Aborted, "transaction must be retried")
		}
	}
	// Do not expose SQL or database contents in API errors.
	return status.Error(codes.Internal, "metadata database operation failed")
}
func id(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(b[:])
}
func timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000000000Z") }
func captionValid(c string) bool   { return utf8.ValidString(c) && utf8.RuneCountInString(c) <= 1000 }

const imageColumns = query.ImageColumns

type scanner interface{ Scan(...any) error }

func scanImage(row scanner) (*pb.Image, error) {
	i := &pb.Image{}
	var created time.Time
	err := row.Scan(&i.ImageId, &i.OwnerId, &i.Caption, &i.Status, &i.LikesCount, &i.CommentsCount, &i.SharesCount, &i.ObjectKey, &created)
	i.CreatedAt = timestamp(created)
	return i, err
}
func readImage(ctx context.Context, tx *sql.Tx, imageID string) (*pb.Image, error) {
	// Every caller changes this image. Lock before checking its state so a
	// concurrent completion cannot resurrect a deleted image.
	return scanImage(tx.QueryRowContext(ctx, `SELECT `+imageColumns+` FROM images WHERE image_id=$1 FOR UPDATE`, imageID))
}
func activeImage(ctx context.Context, tx *sql.Tx, imageID string) (*pb.Image, error) {
	i, err := readImage(ctx, tx, imageID)
	if err != nil {
		return nil, err
	}
	if i.Status == "DELETED" {
		return nil, status.Error(codes.FailedPrecondition, "image is deleted")
	}
	return i, nil
}

func (s *Server) CreateImage(ctx context.Context, r *pb.CreateImageRequest) (*pb.CreateImageResponse, error) {
	if r.IdempotencyKey == "" || r.OwnerId == "" || !captionValid(r.Caption) || r.ResponseDelayMs < 0 || r.ResponseDelayMs > 10000 {
		return nil, status.Error(codes.InvalidArgument, "key, owner and valid caption are required; demo delay must be 0..10000 ms")
	}
	created := false
	out := &pb.CreateImageResponse{}
	response, err := write(ctx, s, "CreateImage", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		if err := userExists(ctx, tx, r.OwnerId); err != nil {
			return err
		}
		i, err := scanImage(tx.QueryRowContext(ctx, `INSERT INTO images(image_id,owner_id,caption,object_key)
            VALUES($1,$2,$3,$4) RETURNING `+imageColumns, id("img-"), r.OwnerId, r.Caption, r.ObjectKey))
		out.Image = i
		created = true
		return err
	})
	// Fault AFTER commit: cancellation stops the wait, but cannot undo the write.
	if err == nil && created && r.ResponseDelayMs > 0 {
		timer := time.NewTimer(time.Duration(r.ResponseDelayMs) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
	return response, err
}
func (s *Server) GetImage(ctx context.Context, r *pb.GetImageRequest) (*pb.GetImageResponse, error) {
	cached, generation := s.lookupImageCache(ctx, r.ImageId)
	if cached != nil {
		return &pb.GetImageResponse{Image: cached}, nil
	}
	i, err := scanImage(s.db.QueryRowContext(ctx, query.GetImage, r.ImageId))
	if err != nil {
		return nil, dbError(ctx, err)
	}
	s.fillImageCache(ctx, i, generation)
	return &pb.GetImageResponse{Image: i}, nil
}

// EnableAsyncProcessing configures CompleteUpload to queue object validation.
// Call it during startup, before accepting requests.
func (s *Server) EnableAsyncProcessing() { s.asyncProcessing = true }

func (s *Server) CompleteUpload(ctx context.Context, r *pb.CompleteUploadRequest) (*pb.GetImageResponse, error) {
	out := &pb.GetImageResponse{}
	return write(ctx, s, "CompleteUpload", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		i, err := activeImage(ctx, tx, r.ImageId)
		if err != nil {
			return err
		}
		if i.Status == "PENDING" {
			if i.ObjectKey == "" {
				return status.Error(codes.FailedPrecondition, "upload an object before completion")
			}
			i.Status = "READY"
			if s.asyncProcessing {
				i.Status = "PROCESSING"
				if err := jobs.Enqueue(ctx, tx, r.ImageId); err != nil {
					return err
				}
			}
			if _, err = tx.ExecContext(ctx, `UPDATE images SET status=$2,updated_at=clock_timestamp() WHERE image_id=$1`, r.ImageId, i.Status); err != nil {
				return err
			}
		}
		out.Image = i
		return nil
	})
}
func (s *Server) UpdateImage(ctx context.Context, r *pb.UpdateImageRequest) (*pb.GetImageResponse, error) {
	if r.IdempotencyKey == "" || !captionValid(r.Caption) {
		return nil, status.Error(codes.InvalidArgument, "key and caption of at most 1000 characters required")
	}
	out := &pb.GetImageResponse{}
	return write(ctx, s, "UpdateImage", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		i, err := activeImage(ctx, tx, r.ImageId)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE images SET caption=$1,updated_at=clock_timestamp() WHERE image_id=$2`, r.Caption, r.ImageId); err != nil {
			return err
		}
		i.Caption = r.Caption
		out.Image = i
		return nil
	})
}
func (s *Server) DeleteImage(ctx context.Context, r *pb.DeleteImageRequest) (*pb.GetImageResponse, error) {
	out := &pb.GetImageResponse{}
	return write(ctx, s, "DeleteImage", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		i, err := readImage(ctx, tx, r.ImageId)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE images SET status='DELETED',deleted_at=COALESCE(deleted_at,clock_timestamp()),updated_at=clock_timestamp() WHERE image_id=$1 AND status<>'DELETED'`, r.ImageId); err != nil {
			return err
		}
		i.Status = "DELETED"
		out.Image = i
		return nil
	})
}

// Cursor includes both sort fields: timestamps alone can tie. This is keyset
// pagination, so new inserts do not shift offsets between page requests.
type cursor struct {
	CreatedAt string `json:"created_at"`
	ID        string `json:"id"`
}

func (s *Server) ListUserImages(ctx context.Context, r *pb.ListUserImagesRequest) (*pb.ListUserImagesResponse, error) {
	limit := r.Limit
	if limit == 0 {
		limit = 20
	}
	if r.OwnerId == "" || limit < 1 || limit > 100 {
		return nil, status.Error(codes.InvalidArgument, "owner and limit 1..100 required")
	}
	statement := query.ListOwnerImages
	args := []any{r.OwnerId, limit + 1}
	if r.Cursor != "" {
		var c cursor
		b, err := base64.RawURLEncoding.DecodeString(r.Cursor)
		if err != nil || json.Unmarshal(b, &c) != nil || c.ID == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid cursor")
		}
		createdAt, err := time.Parse(time.RFC3339Nano, c.CreatedAt)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid cursor timestamp")
		}
		statement = query.ListOwnerImagesCursor
		args = []any{r.OwnerId, createdAt, c.ID, limit + 1}
	}
	if s.replica != nil {
		if s.replica.ready() {
			replicaCtx, cancel := context.WithTimeout(ctx, replicaQueryTimeout)
			page, err := readImagePage(replicaCtx, s.replica.db, statement, args, limit)
			cancel()
			if err == nil {
				s.replica.lists.Add(1)
				return page, nil
			}
		}
		if ctx.Err() != nil {
			return nil, dbError(ctx, ctx.Err())
		}
		s.replica.fallbacks.Add(1)
	}
	page, err := readImagePage(ctx, s.db, statement, args, limit)
	if err != nil {
		return nil, dbError(ctx, err)
	}
	return page, nil
}

func readImagePage(ctx context.Context, db *sql.DB, statement string, args []any, limit int32) (*pb.ListUserImagesResponse, error) {
	rows, err := db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &pb.ListUserImagesResponse{}
	for rows.Next() {
		i, err := scanImage(rows)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out.Items) > int(limit) {
		out.Items = out.Items[:limit]
		last := out.Items[len(out.Items)-1]
		b, _ := json.Marshal(cursor{CreatedAt: last.CreatedAt, ID: last.ImageId})
		out.NextCursor = base64.RawURLEncoding.EncodeToString(b)
	}
	return out, nil
}
func (s *Server) CreateUser(ctx context.Context, r *pb.CreateUserRequest) (*pb.CreateUserResponse, error) {
	if strings.TrimSpace(r.Username) == "" || utf8.RuneCountInString(r.Username) > 32 {
		return nil, status.Error(codes.InvalidArgument, "username must be 1..32 characters")
	}
	out := &pb.CreateUserResponse{}
	return write(ctx, s, "CreateUser", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		out.User = &pb.User{UserId: id("usr-"), Username: r.Username}
		var created time.Time
		err := tx.QueryRowContext(ctx, `INSERT INTO users(user_id,username) VALUES($1,$2) RETURNING created_at`, out.User.UserId, out.User.Username).Scan(&created)
		out.User.CreatedAt = timestamp(created)
		return err
	})
}
func userExists(ctx context.Context, tx *sql.Tx, userID string) error {
	var exists int
	return tx.QueryRowContext(ctx, `SELECT 1 FROM users WHERE user_id=$1`, userID).Scan(&exists)
}
func (s *Server) CreateComment(ctx context.Context, r *pb.CreateCommentRequest) (*pb.CreateCommentResponse, error) {
	if strings.TrimSpace(r.Text) == "" || utf8.RuneCountInString(r.Text) > 1000 {
		return nil, status.Error(codes.InvalidArgument, "comment must be 1..1000 characters")
	}
	out := &pb.CreateCommentResponse{}
	return write(ctx, s, "CreateComment", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		if _, err := activeImage(ctx, tx, r.ImageId); err != nil {
			return err
		}
		if err := userExists(ctx, tx, r.UserId); err != nil {
			return err
		}
		out.Comment = &pb.Comment{CommentId: id("cmt-"), ImageId: r.ImageId, UserId: r.UserId, Text: r.Text}
		var created time.Time
		if err := tx.QueryRowContext(ctx, `INSERT INTO comments(comment_id,image_id,user_id,text) VALUES($1,$2,$3,$4) RETURNING created_at`, out.Comment.CommentId, r.ImageId, r.UserId, r.Text).Scan(&created); err != nil {
			return err
		}
		out.Comment.CreatedAt = timestamp(created)
		_, err := tx.ExecContext(ctx, `UPDATE images SET comments_count=comments_count+1,updated_at=clock_timestamp() WHERE image_id=$1`, r.ImageId)
		return err
	})
}
func (s *Server) LikeImage(ctx context.Context, r *pb.LikeImageRequest) (*pb.LikeImageResponse, error) {
	out := &pb.LikeImageResponse{}
	return write(ctx, s, "LikeImage", "", r, out, func(tx *sql.Tx) error {
		i, err := activeImage(ctx, tx, r.ImageId)
		if err != nil {
			return err
		}
		if err := userExists(ctx, tx, r.UserId); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO likes(image_id,user_id) VALUES($1,$2) ON CONFLICT (image_id,user_id) DO NOTHING`, r.ImageId, r.UserId)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		out.LikesCount = i.LikesCount
		if n == 1 {
			err = tx.QueryRowContext(ctx, `UPDATE images SET likes_count=likes_count+1,updated_at=clock_timestamp() WHERE image_id=$1 RETURNING likes_count`, r.ImageId).Scan(&out.LikesCount)
		}
		if err != nil {
			return err
		}
		return nil
	})
}
func (s *Server) CreateShareLink(ctx context.Context, r *pb.CreateShareLinkRequest) (*pb.CreateShareLinkResponse, error) {
	seconds := r.ExpiresInSeconds
	if seconds == 0 {
		seconds = 3600
	}
	if seconds < 1 || seconds > 604800 {
		return nil, status.Error(codes.InvalidArgument, "share expiry must be 1..604800 seconds")
	}
	out := &pb.CreateShareLinkResponse{}
	return write(ctx, s, "CreateShareLink", r.IdempotencyKey, r, out, func(tx *sql.Tx) error {
		if _, err := activeImage(ctx, tx, r.ImageId); err != nil {
			return err
		}
		if err := userExists(ctx, tx, r.UserId); err != nil {
			return err
		}
		out.Token = id("")
		created := time.Now().UTC().Truncate(time.Microsecond)
		expires := created.Add(time.Duration(seconds) * time.Second)
		out.ExpiresAt = timestamp(expires)
		if _, err := tx.ExecContext(ctx, `INSERT INTO share_links(token,image_id,user_id,created_at,expires_at) VALUES($1,$2,$3,$4,$5)`, out.Token, r.ImageId, r.UserId, created, expires); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE images SET shares_count=shares_count+1,updated_at=clock_timestamp() WHERE image_id=$1`, r.ImageId)
		return err
	})
}
