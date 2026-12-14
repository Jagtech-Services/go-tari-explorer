package server

import (
	"html/template"
	"log"
	"mime"
	"net/http"
	"strconv"
	"strings"
)

var errorPage = template.Must(template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/error.html"))

// Full-page browser navigations need a mobile viewport and a way back.
// Keep plain-text errors for image requests, fragments and other clients.
func wantsErrorPage(r *http.Request) bool {
	if strings.HasSuffix(r.URL.Path, ".png") || r.Header.Get("HX-Request") == "true" {
		return false
	}
	for _, entry := range strings.Split(r.Header.Get("Accept"), ",") {
		kind, params, err := mime.ParseMediaType(strings.TrimSpace(entry))
		if err != nil || kind != "text/html" {
			continue
		}
		if raw, ok := params["q"]; ok {
			q, err := strconv.ParseFloat(raw, 64)
			return err == nil && q > 0 && q <= 1
		}
		return true
	}
	return false
}

func pageError(w http.ResponseWriter, r *http.Request, message string, code int) {
	w.Header().Add("Vary", "Accept")
	w.Header().Set("Cache-Control", "no-store")
	if !wantsErrorPage(r) {
		http.Error(w, message, code)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	if err := errorPage.Execute(w, struct {
		Status         int
		Title, Message string
	}{code, http.StatusText(code), message}); err != nil {
		log.Printf("server: render error: %v", err)
	}
}
