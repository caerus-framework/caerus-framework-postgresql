package cf_postgres

import (
	"bytes"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	cf_configuration "github.com/caerus-framework/caerus-framework-configuration"
)

func TestParseDSN(t *testing.T) {
	cfg, err := ParseDSN("postgres://alice:s3cret@db.example:5433/appdb?sslmode=require")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "db.example" || cfg.Port != 5433 || cfg.User != "alice" || cfg.Password != "s3cret" || cfg.Database != "appdb" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if cfg.SSLMode != "require" {
		t.Fatalf("SSLMode = %q", cfg.SSLMode)
	}
}

func TestParseDSNInvalidDoesNotEchoPassword(t *testing.T) {
	_, err := ParseDSN("postgres://alice:LEAKSECRET@[")
	if err == nil {
		t.Fatal("want parse error")
	}
	if strings.Contains(err.Error(), "LEAKSECRET") {
		t.Fatalf("password leaked in error: %v", err)
	}
}

func TestPostgresConfigPasswordSecretTag(t *testing.T) {
	f, ok := reflect.TypeOf(PostgresConfig{}).FieldByName("Password")
	if !ok {
		t.Fatal("PostgresConfig.Password missing")
	}
	if got := f.Tag.Get("secret"); got != "redact" {
		t.Fatalf("Password secret tag = %q, want redact", got)
	}
}

func TestPostgresConfigLogArgsNeverCleartext(t *testing.T) {
	cfg := PostgresConfig{Host: "db.example", Password: "s3cret-value", Database: "app"}
	var buf bytes.Buffer
	l := slog.New(slog.NewTextHandler(&buf, nil))
	l.Info("summary", cf_configuration.LogArgs(cfg)...)
	out := buf.String()
	if strings.Contains(out, "s3cret-value") {
		t.Fatalf("password leaked: %s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Fatalf("want [redacted] in %s", out)
	}
	if !strings.Contains(out, "host=db.example") {
		t.Fatalf("host should stay visible: %s", out)
	}
}

func TestOverlayDSNWins(t *testing.T) {
	cfg := PostgresConfig{Host: "file-host", Port: 1, User: "file-user", Database: "file-db"}
	if err := OverlayDSN(&cfg, "postgres://env:pw@env-host:9999/envdb?sslmode=disable"); err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "env-host" || cfg.Port != 9999 || cfg.User != "env" || cfg.Password != "pw" || cfg.Database != "envdb" {
		t.Fatalf("overlay failed: %+v", cfg)
	}
	if cfg.SSLMode != "disable" {
		t.Fatalf("SSLMode = %q", cfg.SSLMode)
	}
}

// fuzzPGSecret is planted in every fuzz input. An error must never echo it.
const fuzzPGSecret = "fuzz-secret"

var fuzzPGSeeds = []string{
	"@db.example:5433/appdb?sslmode=require",
	"@[",
	"@db.example:notaport/appdb",
	"@db.example/appdb?sslmode=%zz",
	"@/appdb?host=/var/run/postgresql",
	"",
}

func FuzzParseDSN(f *testing.F) {
	for _, s := range fuzzPGSeeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, rest string) {
		_, err := ParseDSN("postgres://alice:" + fuzzPGSecret + "@" + rest)
		if err != nil && strings.Contains(err.Error(), fuzzPGSecret) {
			t.Fatalf("error echoes the password for %q: %v", rest, err)
		}
	})
}

func FuzzParseDSNKeyword(f *testing.F) {
	for _, s := range []string{
		"host=db.example port=5433 dbname=appdb sslmode=require",
		"port=notaport",
		"sslmode='",
		"=",
		"",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, rest string) {
		_, err := ParseDSN("host=db.example password=" + fuzzPGSecret + " " + rest)
		if err != nil && strings.Contains(err.Error(), fuzzPGSecret) {
			t.Fatalf("error echoes the password for %q: %v", rest, err)
		}
	})
}

func FuzzOverlayDSN(f *testing.F) {
	for _, s := range fuzzPGSeeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, rest string) {
		cfg := PostgresConfig{Host: "file-host", Port: 1, User: "file-user", Password: "file-pw", Database: "file-db", SSLMode: "verify-full", MaxConns: 3}
		before := cfg
		err := OverlayDSN(&cfg, "postgres://alice:"+fuzzPGSecret+"@"+rest)
		if err == nil {
			return
		}
		if strings.Contains(err.Error(), fuzzPGSecret) {
			t.Fatalf("error echoes the password for %q: %v", rest, err)
		}
		if !reflect.DeepEqual(before, cfg) {
			t.Fatalf("failed overlay changed config for %q: %+v -> %+v", rest, before, cfg)
		}
	})
}
