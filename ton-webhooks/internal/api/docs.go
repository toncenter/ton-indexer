package api

import (
	"bytes"
	"net/http"
	"strings"
	"time"

	swaggerFiles "github.com/swaggo/files/v2"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

// Documentation is public on the API listener; management routes still require
// an owner. The same-origin schema and embedded assets need no external services.
func registerDocs(mux *http.ServeMux) {
	const base = "/api/webhooks/"
	mux.HandleFunc("GET "+base+"{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		http.ServeContent(w, r, "index.html", time.Time{}, strings.NewReader(swaggerHTML))
	})
	spec := contract.Specification()
	mux.HandleFunc("GET "+base+"openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeContent(w, r, "openapi.yaml", time.Time{}, bytes.NewReader(spec))
	})
	for _, name := range []string{"swagger-ui.css", "swagger-ui-bundle.js"} {
		mux.HandleFunc("GET "+base+name, func(w http.ResponseWriter, r *http.Request) {
			http.ServeFileFS(w, r, swaggerFiles.FS, name)
		})
	}
}

const swaggerHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>TON Webhooks API</title>
  <link rel="icon" href="data:,">
  <link rel="stylesheet" href="./swagger-ui.css">
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="./swagger-ui-bundle.js"></script>
  <script>
    window.ui = SwaggerUIBundle({
      url: "./openapi.yaml",
      dom_id: "#swagger-ui",
      deepLinking: true,
      docExpansion: "list",
      validatorUrl: null,
      persistAuthorization: false,
      queryConfigEnabled: false,
      presets: [SwaggerUIBundle.presets.apis],
      layout: "BaseLayout"
    });
  </script>
</body>
</html>
`
