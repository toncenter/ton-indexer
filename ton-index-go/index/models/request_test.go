package models

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func TestBalanceChangesRequestHashFormats(t *testing.T) {
	fiber.SetParserDecoder(fiber.ParserConfig{
		IgnoreUnknownKeys: true,
		ParserType: []fiber.ParserType{
			{Customtype: HashType(""), Converter: HashConverter},
		},
		ZeroEmpty: true,
	})
	const want = HashType("vzLdrRiyKM0ft0wDXFZO2Wpx949s8Sypt0auvoeZmt0=")
	cases := map[string]string{
		"hex":       "bf32ddad18b228cd1fb74c035c564ed96a71f78f6cf12ca9b746aebe87999add",
		"0x hex":    "0xbf32ddad18b228cd1fb74c035c564ed96a71f78f6cf12ca9b746aebe87999add",
		"base64":    "vzLdrRiyKM0ft0wDXFZO2Wpx949s8Sypt0auvoeZmt0%3D",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			app := fiber.New()
			var got BalanceChangesRequest
			app.Get("/", func(c *fiber.Ctx) error {
				if err := c.QueryParser(&got); err != nil {
					return err
				}
				return nil
			})
			resp, err := app.Test(httptest.NewRequest("GET", "/?trace_id="+raw+"&action_id="+raw, nil))
			if err != nil || resp.StatusCode != 200 {
				t.Fatalf("request failed: %v %v", err, resp)
			}
			if got.TraceId == nil || *got.TraceId != want {
				t.Errorf("trace_id = %v, want %s", got.TraceId, want)
			}
			if got.ActionId == nil || *got.ActionId != want {
				t.Errorf("action_id = %v, want %s", got.ActionId, want)
			}
		})
	}
}
