package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ServerConfig holds all configuration for the central PD-backed cache-server.
type ServerConfig struct {
	ListenAddr             string        `yaml:"listen_addr"`
	MetricsAddr            string        `yaml:"metrics_addr"`
	DataDir                string        `yaml:"data_dir"`
	Exports                []string      `yaml:"exports"`
	MaxFileSize            ByteSize      `yaml:"max_file_size"`
	InvalidationAckTimeout time.Duration `yaml:"invalidation_ack_timeout"`
	LeaseTTL               time.Duration `yaml:"lease_ttl"`
	RingBufferSize         int           `yaml:"ring_buffer_size"`
	FsyncWrites            bool          `yaml:"fsync_writes"`
}

// MountConfig maps a server export name to a local FUSE mountpoint path.
type MountConfig struct {
	Export     string `yaml:"export"`
	MountPoint string `yaml:"mount_point"`
}

// ClientConfig holds all configuration for the multi-mount FUSE3 sidecar daemon.
type ClientConfig struct {
	ClientID          string        `yaml:"client_id"`
	ServerAddr        string        `yaml:"server_addr"`
	Mounts            []MountConfig `yaml:"mounts"`
	CacheSize         ByteSize      `yaml:"cache_size"`
	MaxFileSize       ByteSize      `yaml:"max_file_size"`
	MaxDirtyBytes     ByteSize      `yaml:"max_dirty_bytes"`
	RPCTimeout        time.Duration `yaml:"rpc_timeout"`
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	UID               int           `yaml:"uid"`
	GID               int           `yaml:"gid"`
	EntryTimeout      time.Duration `yaml:"entry_timeout"`
	AttrTimeout       time.Duration `yaml:"attr_timeout"`
	DirectIO          bool          `yaml:"direct_io"`
	AllowOther        bool          `yaml:"allow_other"`
	HTTPAddr          string        `yaml:"http_addr"`
}

// DefaultServerConfig returns production-safe defaults matching the design plan.
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		ListenAddr:             ":50051",
		MetricsAddr:            ":9090",
		MaxFileSize:            128 * MiB,
		InvalidationAckTimeout: 800 * time.Millisecond,
		LeaseTTL:               5 * time.Second,
		RingBufferSize:         10000,
		FsyncWrites:            true,
	}
}

// DefaultClientConfig returns production-safe defaults matching the design plan.
func DefaultClientConfig() ClientConfig {
	return ClientConfig{
		CacheSize:         1 * GiB,
		MaxFileSize:       128 * MiB,
		MaxDirtyBytes:     256 * MiB,
		RPCTimeout:        2 * time.Second,
		HeartbeatInterval: 1 * time.Second,
		UID:               33,
		GID:               33,
		EntryTimeout:      60 * time.Second,
		AttrTimeout:       60 * time.Second,
		DirectIO:          false,
		AllowOther:        true,
		HTTPAddr:          ":8080",
	}
}

// ValidateExportName ensures an export identifier is a single safe path segment
// with no traversal characters or separators.
func ValidateExportName(name string) error {
	if name == "" {
		return errors.New("export name must not be empty")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("invalid export name %q: traversal segment", name)
	}
	if strings.ContainsAny(name, "/\\\x00") || strings.Contains(name, "..") {
		return fmt.Errorf("invalid export name %q: contains forbidden path characters", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowedPunct := c == '-' || c == '_' || c == '.'
		if !isAlpha && !isDigit && !isAllowedPunct {
			return fmt.Errorf("invalid export name %q: unsupported character %q", name, c)
		}
	}
	return nil
}

// ParseMountsSpec parses a comma-separated list of "export:/abs/mount/path" entries.
func ParseMountsSpec(spec string) ([]MountConfig, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	parts := strings.Split(spec, ",")
	mounts := make([]MountConfig, 0, len(parts))
	for _, raw := range parts {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		exportName, mountPath, ok := strings.Cut(item, ":")
		if !ok {
			return nil, fmt.Errorf("invalid mount spec %q: expected <export>:<mount_path>", item)
		}
		mounts = append(mounts, MountConfig{
			Export:     strings.TrimSpace(exportName),
			MountPoint: strings.TrimSpace(mountPath),
		})
	}
	return mounts, nil
}

// Validate checks all ServerConfig invariants and normalizes DataDir.
func (c *ServerConfig) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("listen_addr must not be empty")
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return errors.New("data_dir must not be empty")
	}
	c.DataDir = filepath.Clean(c.DataDir)

	if len(c.Exports) == 0 {
		return errors.New("at least one export must be configured")
	}
	seenExports := make(map[string]struct{}, len(c.Exports))
	for _, exp := range c.Exports {
		if err := ValidateExportName(exp); err != nil {
			return err
		}
		if _, dup := seenExports[exp]; dup {
			return fmt.Errorf("duplicate export name %q", exp)
		}
		seenExports[exp] = struct{}{}
	}

	if c.MaxFileSize <= 0 {
		return fmt.Errorf("max_file_size must be positive, got %s", c.MaxFileSize)
	}
	if c.InvalidationAckTimeout <= 0 {
		return fmt.Errorf("invalidation_ack_timeout must be positive, got %s", c.InvalidationAckTimeout)
	}
	if c.LeaseTTL <= 0 {
		return fmt.Errorf("lease_ttl must be positive, got %s", c.LeaseTTL)
	}
	if c.LeaseTTL <= c.InvalidationAckTimeout {
		return fmt.Errorf("lease_ttl (%s) must be greater than invalidation_ack_timeout (%s)", c.LeaseTTL, c.InvalidationAckTimeout)
	}
	if c.RingBufferSize <= 0 {
		return fmt.Errorf("ring_buffer_size must be positive, got %d", c.RingBufferSize)
	}
	return nil
}

// Validate checks all ClientConfig invariants and normalizes mount paths.
func (c *ClientConfig) Validate() error {
	if strings.TrimSpace(c.ServerAddr) == "" {
		return errors.New("server_addr must not be empty")
	}
	if len(c.Mounts) == 0 {
		return errors.New("at least one mount must be configured")
	}

	seenExports := make(map[string]struct{}, len(c.Mounts))
	cleanedPaths := make([]string, 0, len(c.Mounts))

	for i := range c.Mounts {
		m := &c.Mounts[i]
		if err := ValidateExportName(m.Export); err != nil {
			return fmt.Errorf("mount[%d]: %w", i, err)
		}
		if _, dup := seenExports[m.Export]; dup {
			return fmt.Errorf("duplicate mount export %q", m.Export)
		}
		seenExports[m.Export] = struct{}{}

		if m.MountPoint == "" {
			return fmt.Errorf("mount[%d] (%s): mount_point must not be empty", i, m.Export)
		}
		if !filepath.IsAbs(m.MountPoint) {
			return fmt.Errorf("mount[%d] (%s): mount_point %q must be an absolute path", i, m.Export, m.MountPoint)
		}
		clean := filepath.Clean(m.MountPoint)
		if clean == "/" {
			return fmt.Errorf("mount[%d] (%s): mount_point must not be root '/'", i, m.Export)
		}
		m.MountPoint = clean

		for _, existing := range cleanedPaths {
			if pathsOverlap(existing, clean) {
				return fmt.Errorf("overlapping mount points: %q and %q", existing, clean)
			}
		}
		cleanedPaths = append(cleanedPaths, clean)
	}

	if c.CacheSize <= 0 {
		return fmt.Errorf("cache_size must be positive, got %s", c.CacheSize)
	}
	if c.MaxFileSize <= 0 {
		return fmt.Errorf("max_file_size must be positive, got %s", c.MaxFileSize)
	}
	if c.MaxFileSize > c.CacheSize {
		return fmt.Errorf("max_file_size (%s) must not exceed cache_size (%s)", c.MaxFileSize, c.CacheSize)
	}
	if c.MaxDirtyBytes <= 0 {
		return fmt.Errorf("max_dirty_bytes must be positive, got %s", c.MaxDirtyBytes)
	}
	if c.MaxDirtyBytes < c.MaxFileSize {
		return fmt.Errorf("max_dirty_bytes (%s) must be at least max_file_size (%s)", c.MaxDirtyBytes, c.MaxFileSize)
	}
	if c.RPCTimeout <= 0 {
		return fmt.Errorf("rpc_timeout must be positive, got %s", c.RPCTimeout)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("heartbeat_interval must be positive, got %s", c.HeartbeatInterval)
	}
	if c.EntryTimeout < 0 {
		return fmt.Errorf("entry_timeout must be non-negative, got %s", c.EntryTimeout)
	}
	if c.AttrTimeout < 0 {
		return fmt.Errorf("attr_timeout must be non-negative, got %s", c.AttrTimeout)
	}
	if c.UID < 0 || int64(c.UID) > math.MaxUint32 {
		return fmt.Errorf("uid out of uint32 range: %d", c.UID)
	}
	if c.GID < 0 || int64(c.GID) > math.MaxUint32 {
		return fmt.Errorf("gid out of uint32 range: %d", c.GID)
	}
	return nil
}

// pathsOverlap returns true if a == b or either path is an ancestor directory of the other.
func pathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	sep := string(filepath.Separator)
	return strings.HasPrefix(a, b+sep) || strings.HasPrefix(b, a+sep)
}

// LoadServerConfig loads defaults, overlays an optional YAML file, applies
// FUSECACHE_SERVER_* environment overrides, and validates the resulting config.
func LoadServerConfig(yamlPath string, lookupEnv func(string) (string, bool)) (*ServerConfig, error) {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	cfg := DefaultServerConfig()
	if yamlPath != "" {
		raw, err := os.ReadFile(yamlPath)
		if err != nil {
			return nil, fmt.Errorf("read server config %q: %w", yamlPath, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("parse server config %q: %w", yamlPath, err)
		}
	}

	if v, ok := lookupEnv("FUSECACHE_SERVER_LISTEN_ADDR"); ok {
		cfg.ListenAddr = v
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_METRICS_ADDR"); ok {
		cfg.MetricsAddr = v
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_DATA_DIR"); ok {
		cfg.DataDir = v
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_EXPORTS"); ok {
		var exports []string
		for _, part := range strings.Split(v, ",") {
			if s := strings.TrimSpace(part); s != "" {
				exports = append(exports, s)
			}
		}
		cfg.Exports = exports
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_MAX_FILE_SIZE"); ok {
		sz, err := ParseByteSize(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_SERVER_MAX_FILE_SIZE: %w", err)
		}
		cfg.MaxFileSize = sz
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_INVALIDATION_ACK_TIMEOUT"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_SERVER_INVALIDATION_ACK_TIMEOUT: %w", err)
		}
		cfg.InvalidationAckTimeout = d
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_LEASE_TTL"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_SERVER_LEASE_TTL: %w", err)
		}
		cfg.LeaseTTL = d
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_RING_BUFFER_SIZE"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_SERVER_RING_BUFFER_SIZE: %w", err)
		}
		cfg.RingBufferSize = n
	}
	if v, ok := lookupEnv("FUSECACHE_SERVER_FSYNC_WRITES"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_SERVER_FSYNC_WRITES: %w", err)
		}
		cfg.FsyncWrites = b
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadClientConfig loads defaults, overlays an optional YAML file, applies
// FUSECACHE_CLIENT_* environment overrides, and validates the resulting config.
func LoadClientConfig(yamlPath string, lookupEnv func(string) (string, bool)) (*ClientConfig, error) {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	cfg := DefaultClientConfig()
	if yamlPath != "" {
		raw, err := os.ReadFile(yamlPath)
		if err != nil {
			return nil, fmt.Errorf("read client config %q: %w", yamlPath, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("parse client config %q: %w", yamlPath, err)
		}
	}

	if v, ok := lookupEnv("FUSECACHE_CLIENT_ID"); ok {
		cfg.ClientID = v
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_SERVER_ADDR"); ok {
		cfg.ServerAddr = v
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_MOUNTS"); ok {
		mounts, err := ParseMountsSpec(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_MOUNTS: %w", err)
		}
		cfg.Mounts = mounts
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_CACHE_SIZE"); ok {
		sz, err := ParseByteSize(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_CACHE_SIZE: %w", err)
		}
		cfg.CacheSize = sz
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_MAX_FILE_SIZE"); ok {
		sz, err := ParseByteSize(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_MAX_FILE_SIZE: %w", err)
		}
		cfg.MaxFileSize = sz
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_MAX_DIRTY_BYTES"); ok {
		sz, err := ParseByteSize(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_MAX_DIRTY_BYTES: %w", err)
		}
		cfg.MaxDirtyBytes = sz
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_RPC_TIMEOUT"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_RPC_TIMEOUT: %w", err)
		}
		cfg.RPCTimeout = d
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_HEARTBEAT_INTERVAL"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_HEARTBEAT_INTERVAL: %w", err)
		}
		cfg.HeartbeatInterval = d
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_UID"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_UID: %w", err)
		}
		cfg.UID = n
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_GID"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_GID: %w", err)
		}
		cfg.GID = n
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_ENTRY_TIMEOUT"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_ENTRY_TIMEOUT: %w", err)
		}
		cfg.EntryTimeout = d
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_ATTR_TIMEOUT"); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_ATTR_TIMEOUT: %w", err)
		}
		cfg.AttrTimeout = d
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_DIRECT_IO"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_DIRECT_IO: %w", err)
		}
		cfg.DirectIO = b
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_ALLOW_OTHER"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("FUSECACHE_CLIENT_ALLOW_OTHER: %w", err)
		}
		cfg.AllowOther = b
	}
	if v, ok := lookupEnv("FUSECACHE_CLIENT_HTTP_ADDR"); ok {
		cfg.HTTPAddr = v
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}
