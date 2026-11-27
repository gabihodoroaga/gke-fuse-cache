package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseByteSize(t *testing.T) {
	tests := []struct {
		raw     string
		want    ByteSize
		wantErr bool
	}{
		{"0", 0, false},
		{"512", 512, false},
		{"512B", 512, false},
		{"1KiB", 1024, false},
		{"1KB", 1000, false},
		{"128MiB", 128 * MiB, false},
		{"128MB", 128 * MB, false},
		{"1GiB", 1 * GiB, false},
		{"2GB", 2 * GB, false},
		{"1TiB", 1 * TiB, false},
		{"", 0, true},
		{"-10MiB", 0, true},
		{"abc", 0, true},
		{"10XB", 0, true},
	}

	for _, tc := range tests {
		got, err := ParseByteSize(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseByteSize(%q) err=%v, wantErr=%v", tc.raw, err, tc.wantErr)
			continue
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("ParseByteSize(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	t.Run("valid server config", func(t *testing.T) {
		cfg := DefaultServerConfig()
		cfg.DataDir = "/data/prestashop"
		cfg.Exports = []string{"img", "upload", "modules", "var-cache"}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected valid server config, got: %v", err)
		}
	})

	t.Run("invalid server configs", func(t *testing.T) {
		cases := []struct {
			name    string
			mutate  func(*ServerConfig)
			errPart string
		}{
			{
				name:    "empty listen addr",
				mutate:  func(c *ServerConfig) { c.ListenAddr = "" },
				errPart: "listen_addr",
			},
			{
				name:    "empty data dir",
				mutate:  func(c *ServerConfig) { c.DataDir = "" },
				errPart: "data_dir",
			},
			{
				name:    "no exports",
				mutate:  func(c *ServerConfig) { c.Exports = nil },
				errPart: "at least one export",
			},
			{
				name:    "path traversal export ..",
				mutate:  func(c *ServerConfig) { c.Exports = []string{"../secret"} },
				errPart: "invalid export name",
			},
			{
				name:    "path separator in export",
				mutate:  func(c *ServerConfig) { c.Exports = []string{"var/cache"} },
				errPart: "invalid export name",
			},
			{
				name:    "dot export",
				mutate:  func(c *ServerConfig) { c.Exports = []string{"."} },
				errPart: "invalid export name",
			},
			{
				name:    "duplicate exports",
				mutate:  func(c *ServerConfig) { c.Exports = []string{"img", "img"} },
				errPart: "duplicate export",
			},
			{
				name:    "zero max_file_size",
				mutate:  func(c *ServerConfig) { c.MaxFileSize = 0 },
				errPart: "max_file_size",
			},
			{
				name:    "negative ack timeout",
				mutate:  func(c *ServerConfig) { c.InvalidationAckTimeout = -1 * time.Millisecond },
				errPart: "invalidation_ack_timeout",
			},
			{
				name:    "zero lease ttl",
				mutate:  func(c *ServerConfig) { c.LeaseTTL = 0 },
				errPart: "lease_ttl",
			},
			{
				name: "lease ttl not greater than ack timeout",
				mutate: func(c *ServerConfig) {
					c.InvalidationAckTimeout = 2 * time.Second
					c.LeaseTTL = 2 * time.Second
				},
				errPart: "lease_ttl",
			},
			{
				name:    "zero ring buffer",
				mutate:  func(c *ServerConfig) { c.RingBufferSize = 0 },
				errPart: "ring_buffer_size",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := DefaultServerConfig()
				cfg.DataDir = "/data"
				cfg.Exports = []string{"img"}
				tc.mutate(&cfg)
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.errPart)
				}
				if !strings.Contains(err.Error(), tc.errPart) {
					t.Fatalf("expected error containing %q, got %q", tc.errPart, err.Error())
				}
			})
		}
	})

	t.Run("valid client config", func(t *testing.T) {
		cfg := DefaultClientConfig()
		cfg.ServerAddr = "cache-server:50051"
		cfg.Mounts = []MountConfig{
			{Export: "img", MountPoint: "/mnt/fuse/img"},
			{Export: "upload", MountPoint: "/mnt/fuse/upload"},
			{Export: "modules", MountPoint: "/mnt/fuse/modules"},
			{Export: "var-cache", MountPoint: "/mnt/fuse/var-cache"},
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected valid client config, got: %v", err)
		}
	})

	t.Run("invalid client configs", func(t *testing.T) {
		baseValid := func() ClientConfig {
			cfg := DefaultClientConfig()
			cfg.ServerAddr = "cache-server:50051"
			cfg.Mounts = []MountConfig{
				{Export: "img", MountPoint: "/mnt/fuse/img"},
			}
			return cfg
		}

		cases := []struct {
			name    string
			mutate  func(*ClientConfig)
			errPart string
		}{
			{
				name:    "empty server addr",
				mutate:  func(c *ClientConfig) { c.ServerAddr = "" },
				errPart: "server_addr",
			},
			{
				name:    "no mounts",
				mutate:  func(c *ClientConfig) { c.Mounts = nil },
				errPart: "at least one mount",
			},
			{
				name: "traversal export name",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{{Export: "../etc", MountPoint: "/mnt/fuse/etc"}}
				},
				errPart: "invalid export name",
			},
			{
				name: "duplicate mount export",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{
						{Export: "img", MountPoint: "/mnt/fuse/img1"},
						{Export: "img", MountPoint: "/mnt/fuse/img2"},
					}
				},
				errPart: "duplicate mount export",
			},
			{
				name: "relative mount path",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{{Export: "img", MountPoint: "mnt/fuse/img"}}
				},
				errPart: "absolute path",
			},
			{
				name: "root mount path",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{{Export: "img", MountPoint: "/"}}
				},
				errPart: "must not be root",
			},
			{
				name: "identical mount paths",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{
						{Export: "img", MountPoint: "/mnt/fuse/shared"},
						{Export: "upload", MountPoint: "/mnt/fuse/shared/"},
					}
				},
				errPart: "overlapping mount points",
			},
			{
				name: "nested overlapping mount paths parent-child",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{
						{Export: "img", MountPoint: "/mnt/fuse"},
						{Export: "upload", MountPoint: "/mnt/fuse/upload"},
					}
				},
				errPart: "overlapping mount points",
			},
			{
				name: "nested overlapping mount paths child-parent",
				mutate: func(c *ClientConfig) {
					c.Mounts = []MountConfig{
						{Export: "upload", MountPoint: "/mnt/fuse/upload/sub"},
						{Export: "img", MountPoint: "/mnt/fuse/upload"},
					}
				},
				errPart: "overlapping mount points",
			},
			{
				name: "max_file_size exceeds cache_size",
				mutate: func(c *ClientConfig) {
					c.CacheSize = 64 * MiB
					c.MaxFileSize = 128 * MiB
				},
				errPart: "must not exceed cache_size",
			},
			{
				name: "max_dirty_bytes smaller than max_file_size",
				mutate: func(c *ClientConfig) {
					c.MaxFileSize = 128 * MiB
					c.MaxDirtyBytes = 64 * MiB
				},
				errPart: "max_dirty_bytes",
			},
			{
				name:    "zero rpc timeout",
				mutate:  func(c *ClientConfig) { c.RPCTimeout = 0 },
				errPart: "rpc_timeout",
			},
			{
				name:    "negative heartbeat interval",
				mutate:  func(c *ClientConfig) { c.HeartbeatInterval = -time.Second },
				errPart: "heartbeat_interval",
			},
			{
				name:    "negative entry timeout",
				mutate:  func(c *ClientConfig) { c.EntryTimeout = -time.Second },
				errPart: "entry_timeout",
			},
			{
				name:    "negative attr timeout",
				mutate:  func(c *ClientConfig) { c.AttrTimeout = -time.Second },
				errPart: "attr_timeout",
			},
			{
				name:    "negative uid",
				mutate:  func(c *ClientConfig) { c.UID = -1 },
				errPart: "uid",
			},
			{
				name:    "overflow uid",
				mutate:  func(c *ClientConfig) { c.UID = math.MaxUint32 + 1 },
				errPart: "uid",
			},
			{
				name:    "negative gid",
				mutate:  func(c *ClientConfig) { c.GID = -1 },
				errPart: "gid",
			},
			{
				name:    "overflow gid",
				mutate:  func(c *ClientConfig) { c.GID = math.MaxUint32 + 1 },
				errPart: "gid",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := baseValid()
				tc.mutate(&cfg)
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.errPart)
				}
				if !strings.Contains(err.Error(), tc.errPart) {
					t.Fatalf("expected error containing %q, got %q", tc.errPart, err.Error())
				}
			})
		}
	})

	t.Run("sibling prefix paths do not overlap", func(t *testing.T) {
		cfg := DefaultClientConfig()
		cfg.ServerAddr = "cache-server:50051"
		cfg.Mounts = []MountConfig{
			{Export: "img", MountPoint: "/mnt/fuse/img"},
			{Export: "img2", MountPoint: "/mnt/fuse/img2"},
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected sibling paths not to overlap, got: %v", err)
		}
	})
}

func TestLoadServerConfigYAMLAndEnv(t *testing.T) {
	dir := t.TempDir()
	yamlFile := filepath.Join(dir, "server.yaml")
	content := `
listen_addr: ":6000"
data_dir: "/var/lib/cache"
exports:
  - img
  - upload
max_file_size: "64MiB"
invalidation_ack_timeout: 500ms
lease_ttl: 4s
ring_buffer_size: 2048
fsync_writes: false
`
	if err := os.WriteFile(yamlFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"FUSECACHE_SERVER_EXPORTS":                  "img,upload,modules,var-cache",
		"FUSECACHE_SERVER_MAX_FILE_SIZE":            "128MiB",
		"FUSECACHE_SERVER_INVALIDATION_ACK_TIMEOUT": "800ms",
		"FUSECACHE_SERVER_FSYNC_WRITES":             "true",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := LoadServerConfig(yamlFile, lookup)
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}
	if cfg.ListenAddr != ":6000" {
		t.Errorf("ListenAddr = %q, want :6000", cfg.ListenAddr)
	}
	if len(cfg.Exports) != 4 || cfg.Exports[3] != "var-cache" {
		t.Errorf("Exports = %v, want 4 exports ending in var-cache", cfg.Exports)
	}
	if cfg.MaxFileSize != 128*MiB {
		t.Errorf("MaxFileSize = %s, want 128MiB", cfg.MaxFileSize)
	}
	if cfg.InvalidationAckTimeout != 800*time.Millisecond {
		t.Errorf("InvalidationAckTimeout = %s, want 800ms", cfg.InvalidationAckTimeout)
	}
	if !cfg.FsyncWrites {
		t.Errorf("FsyncWrites = false, want true")
	}
}

func TestLoadClientConfigYAMLAndEnv(t *testing.T) {
	dir := t.TempDir()
	yamlFile := filepath.Join(dir, "client.yaml")
	content := `
server_addr: "cache-server.default.svc:50051"
mounts:
  - export: img
    mount_point: /mnt/fuse/img
cache_size: "2GiB"
max_file_size: "128MiB"
rpc_timeout: 2s
uid: 33
gid: 33
direct_io: false
`
	if err := os.WriteFile(yamlFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"FUSECACHE_CLIENT_MOUNTS":    "img:/mnt/fuse/img,var-cache:/mnt/fuse/var-cache",
		"FUSECACHE_CLIENT_DIRECT_IO": "true",
		"FUSECACHE_CLIENT_UID":       "1000",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := LoadClientConfig(yamlFile, lookup)
	if err != nil {
		t.Fatalf("LoadClientConfig failed: %v", err)
	}
	if len(cfg.Mounts) != 2 || cfg.Mounts[1].Export != "var-cache" || cfg.Mounts[1].MountPoint != "/mnt/fuse/var-cache" {
		t.Errorf("unexpected mounts: %+v", cfg.Mounts)
	}
	if cfg.CacheSize != 2*GiB {
		t.Errorf("CacheSize = %s, want 2GiB", cfg.CacheSize)
	}
	if !cfg.DirectIO {
		t.Errorf("DirectIO = false, want true")
	}
	if cfg.UID != 1000 || cfg.GID != 33 {
		t.Errorf("UID/GID = %d/%d, want 1000/33", cfg.UID, cfg.GID)
	}
}
