// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package config

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// Inspection is a non-fatal config load used by diagnostics: it keeps the
// loaded config and records parse, validation, and unknown-key problems.
type Inspection struct {
	Config        *Config
	Path          string
	UnknownKeys   []string
	ParseErr      error
	ValidationErr error
}

// Inspect loads config using the same precedence as Load but reports problems
// instead of aborting, so `doctor` can show every failing stage.
func Inspect(flags *pflag.FlagSet) Inspection {
	v := viper.New()
	v.SetEnvPrefix("STREAMPULSE")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	cfg := DefaultConfig()
	setViperDefaults(v, reflect.ValueOf(cfg), "")

	path := configPath(flags)
	in := Inspection{Config: cfg, Path: path}
	if path != "" {
		v.SetConfigFile(path)
		if err := v.ReadInConfig(); err != nil {
			in.ParseErr = fmt.Errorf("read config %s: %w", path, err)
			return in
		}
	}

	if err := v.Unmarshal(cfg); err != nil {
		in.ParseErr = fmt.Errorf("unmarshal config: %w", err)
		return in
	}

	if flags != nil {
		if f := flags.Lookup("brokers"); f != nil {
			if b, err := flags.GetStringSlice("brokers"); err == nil && len(b) > 0 {
				cfg.Brokers = b
			}
		}
	}

	if path != "" {
		in.UnknownKeys = unknownConfigKeys(v.AllSettings(), reflect.TypeOf(Config{}), "")
		sort.Strings(in.UnknownKeys)
	}

	if _, err := Validate(cfg); err != nil {
		in.ValidationErr = err
	}
	in.Config = cfg
	return in
}

// unknownConfigKeys walks a decoded config map against the Config struct
// schema and returns dotted paths for keys that have no mapstructure field.
func unknownConfigKeys(settings map[string]any, t reflect.Type, prefix string) []string {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	var out []string
	for key, value := range settings {
		field, ok := configField(t, key)
		if !ok {
			out = append(out, joinKey(prefix, key))
			continue
		}
		childPrefix := joinKey(prefix, key)
		ft := field.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		switch ft.Kind() {
		case reflect.Struct:
			if m, ok := value.(map[string]any); ok {
				out = append(out, unknownConfigKeys(m, ft, childPrefix)...)
			}
		case reflect.Slice:
			if ft.Elem().Kind() != reflect.Struct {
				continue
			}
			items, ok := value.([]any)
			if !ok {
				continue
			}
			for i, item := range items {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				out = append(out, unknownConfigKeys(m, ft.Elem(), fmt.Sprintf("%s[%d]", childPrefix, i))...)
			}
		}
	}
	return out
}

func configField(t reflect.Type, key string) (reflect.StructField, bool) {
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		tag := strings.Split(sf.Tag.Get("mapstructure"), ",")[0]
		if tag != "" && strings.EqualFold(tag, key) {
			return sf, true
		}
	}
	return reflect.StructField{}, false
}

func joinKey(prefix, key string) string {
	if prefix == "" {
		return key
	}
	return prefix + "." + key
}
