package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactedJSON(t *testing.T) {
	cfg := &JobConfig{
		Job: JobSpec{
			Setting: SettingSpec{Speed: SpeedSpec{Channel: 4}},
			Content: ContentList{
				{
					Reader: PluginSpec{
						Name: "mysqlreader",
						Parameter: json.RawMessage(`{
							"username": "root",
							"password": "my-super-secret-password",
							"accessKey": "AKIA123456",
							"secretKey": "SECRET999",
							"connection": {
								"jdbcUrl": ["jdbc:postgresql://user:dbpass@127.0.0.1:5432/app?password=qpass&sslmode=disable"],
								"table": ["orders"]
							}
						}`),
					},
					Writer: PluginSpec{
						Name:      "streamwriter",
						Parameter: json.RawMessage(`{"print": false}`),
					},
				},
			},
		},
	}

	out := RedactedJSON(cfg)
	for _, secret := range []string{"my-super-secret-password", "AKIA123456", "SECRET999", "dbpass", "qpass"} {
		if strings.Contains(out, secret) {
			t.Fatalf("RedactedJSON leaked secret %q in:\n%s", secret, out)
		}
	}
	if !strings.Contains(out, `"password": "******"`) {
		t.Fatalf("expected masked password in:\n%s", out)
	}
	if !strings.Contains(out, `"username": "root"`) || !strings.Contains(out, `"orders"`) {
		t.Fatalf("non-sensitive fields should remain intact:\n%s", out)
	}
	if strings.Contains(out, `\u0026`) {
		t.Fatalf("RedactedJSON should not HTML-escape '&' as \\u0026:\n%s", out)
	}
	if !strings.Contains(out, "&sslmode=disable") {
		t.Fatalf("expected literal '&' in jdbcUrl:\n%s", out)
	}
}
