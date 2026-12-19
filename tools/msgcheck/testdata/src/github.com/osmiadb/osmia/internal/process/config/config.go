// Package config is a stub of internal/process/config.
package config

import "log/slog"

type Config struct{ Listen string }

func (Config) Settings() []slog.Attr { return nil }
