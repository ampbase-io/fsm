package fake

import (
	"encoding/xml"
	"net/http"
)

// SetVersioning sets what a read of the bucket's versioning configuration says: Enabled,
// Suspended, or empty, the default, for a bucket that never had it. It changes nothing else: the
// fake keeps no old version, whatever is set.
func (f *S3) SetVersioning(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.versioning = status
}

// readVersioning answers GetBucketVersioning. Callers hold f.mu.
func (f *S3) readVersioning(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"VersioningConfiguration"`
		Status  string   `xml:"Status,omitempty"`
	}{Status: f.versioning})
}
