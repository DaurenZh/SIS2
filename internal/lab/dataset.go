// Package lab contains reproducible SIS3 data and workload definitions.
// It is used by the lab commands, never by the production request path.
package lab

import (
	"crypto/md5"
	"fmt"
	"time"
)

const SeedVersion = "sis3-v1"

type Dataset struct {
	Version    string    `json:"version"`
	Anchor     time.Time `json:"anchor"`
	Users      int       `json:"users"`
	Images     int       `json:"images"`
	Likes      int       `json:"likes"`
	Comments   int       `json:"comments"`
	Shares     int       `json:"share_links"`
	Replays    int       `json:"idempotency_records"`
	LargeOwner int       `json:"large_owner_images"`
}

func DefaultDataset() Dataset {
	return Dataset{Version: SeedVersion, Anchor: time.Now().UTC().Truncate(time.Microsecond), Users: 20000, Images: 1000000, Likes: 3000000, Comments: 1000000, Shares: 100000, Replays: 250000, LargeOwner: 50000}
}

func (d Dataset) Validate() error {
	if d.Version != SeedVersion || d.Users < 5 || d.Images < 40 || d.Images%20 != 0 || d.LargeOwner < 20 || d.LargeOwner >= d.Images || d.Likes < 0 || d.Comments < 0 || d.Shares < 0 || d.Replays < 1 || d.Replays > d.Images {
		return fmt.Errorf("invalid lab dataset configuration")
	}
	// Each seeded image/user like pair must be unique.
	if int64(d.Likes) > int64(d.ReadyCount())*int64(d.Users) {
		return fmt.Errorf("too many likes for unique pairs")
	}
	return nil
}

func (d Dataset) ReadyCount() int            { return d.Images / 20 * 18 }
func (d Dataset) ReadyImage(ordinal int) int { return (ordinal-1)/18*20 + (ordinal-1)%18 + 1 }
func (d Dataset) ReadyOrdinal(image int) int { return (image-1)/20*18 + (image-1)%20 + 1 }
func (d Dataset) Owner(image int) int {
	if image <= d.LargeOwner {
		return 1
	}
	return 2 + (image-d.LargeOwner-1)%(d.Users-1)
}
func (d Dataset) Created(image int) time.Time {
	return d.Anchor.Add(-time.Duration((int64(image)*7919)%31536000) * time.Second)
}
func (d Dataset) Caption(image int) string {
	length := 80
	if image%100 == 1 {
		length = 1000
	}
	b := make([]byte, length)
	for n := range b {
		b[n] = 'a'
	}
	return string(b)
}
func (d Dataset) ObjectKey(image int) string { return fmt.Sprintf("lab/%09d.png", image) }

// MD5 supplies deterministic test identifiers, not passwords or security tokens.
// IDs retain the existing API prefix and 32 hexadecimal characters.
func ImageID(n int) string {
	return fmt.Sprintf("img-%x", md5.Sum([]byte(fmt.Sprint("sis3-image-", n))))
}
func UserID(n int) string { return fmt.Sprintf("usr-%x", md5.Sum([]byte(fmt.Sprint("sis3-user-", n)))) }

func (d Dataset) LikeUser(readyOrdinal, round int) int {
	return 1 + (readyOrdinal*97+round*7919)%d.Users
}

// Traffic is deterministic and independent of goroutine scheduling. Eight of
// every ten reads target the first 20% of READY images; two target the remainder.
func (d Dataset) ReadTarget(sequence uint64) int {
	x := sequence + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	hot := d.ReadyCount() / 5
	ordinal := 1 + int(x%uint64(hot))
	if sequence%5 == 4 {
		ordinal = hot + 1 + int(x%uint64(d.ReadyCount()-hot))
	}
	return d.ReadyImage(ordinal)
}

// NewLike visits a permutation of READY images per round and uses user rounds
// outside those used by the seed. This avoids benchmarking accidental replays.
func (d Dataset) NewLike(sequence uint64) (int, int) {
	ready := uint64(d.ReadyCount())
	ordinal := int((sequence%ready)*7919%ready) + 1
	round := int(sequence/ready) + 100
	return d.ReadyImage(ordinal), d.LikeUser(ordinal, round)
}
