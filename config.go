package vmalertreceiver

import (
	"errors"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
)

type Config struct {
	MaxConcurrentRequests   int   `mapstructure:"max_concurrent_requests"`
	MaxPoints               int   `mapstructure:"max_points"`
	MaxLabelsPerSeries      int   `mapstructure:"max_labels_per_series"`
	MaxAttributes           int   `mapstructure:"max_attributes"`
	MaxAttributeBytes       int64 `mapstructure:"max_attribute_bytes"`
	confighttp.ServerConfig `mapstructure:",squash"`
}

func defaultConfig() component.Config {
	serverCfg := confighttp.NewDefaultServerConfig()
	serverCfg.NetAddr.Endpoint = "localhost:8428"
	serverCfg.MaxRequestBodySize = 32 << 20
	serverCfg.CompressionAlgorithms = []string{"zstd", "snappy"}
	return &Config{
		ServerConfig:          serverCfg,
		MaxConcurrentRequests: 4,
		MaxPoints:             100_000,
		MaxLabelsPerSeries:    128,
		MaxAttributes:         500_000,
		MaxAttributeBytes:     32 << 20,
	}
}

func (c *Config) Validate() error {
	if c.MaxConcurrentRequests < 1 || c.MaxConcurrentRequests > 1024 {
		return errors.New("max_concurrent_requests must be between 1 and 1024")
	}
	if c.MaxRequestBodySize < 1024 || c.MaxRequestBodySize > 1<<30 {
		return errors.New("max_request_body_size must be between 1024 and 1073741824")
	}
	if c.MaxPoints <= 0 || c.MaxLabelsPerSeries <= 0 || c.MaxAttributes <= 0 || c.MaxAttributeBytes <= 0 {
		return errors.New("max_points, max_labels_per_series, max_attributes and max_attribute_bytes must be positive")
	}
	if len(c.CompressionAlgorithms) == 0 {
		return errors.New("at least one encoding is required")
	}
	for _, encoding := range c.CompressionAlgorithms {
		if encoding != "zstd" && encoding != "snappy" {
			return errors.New("only zstd and snappy are supported")
		}
	}
	return nil
}
