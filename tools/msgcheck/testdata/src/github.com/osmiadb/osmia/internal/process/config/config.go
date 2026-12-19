// Package config is a stub of internal/process/config.
package config

import "log/slog"

type Secret struct{ value string }

func NewSecret(v string) Secret { return Secret{value: v} }
func (s Secret) Value() string  { return s.value }

type Config struct{ Listen string }

func (Config) Settings() []slog.Attr { return nil }
