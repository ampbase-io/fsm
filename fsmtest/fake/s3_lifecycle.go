package fake

import (
	"encoding/xml"
	"net/http"
)

// abortUploadsAfter is the age, in days, a rule that expires nothing aborts incomplete multipart
// uploads at. Any age would do: the rule exists to have an action that deletes no object.
const abortUploadsAfter = 7

// LifecycleRule is one rule of the bucket's lifecycle configuration, reduced to what decides
// whether it can delete an object: where it applies, whether it is on, and whether it expires.
type LifecycleRule struct {
	ID     string
	Prefix string

	// Disabled is a rule that is stored but not applied.
	Disabled bool

	// ExpireDays is the age current objects expire at. Zero is a rule that expires nothing — it
	// only aborts incomplete multipart uploads.
	ExpireDays int
}

// SetLifecycle replaces the bucket's lifecycle configuration. With no rules the bucket has none,
// and a read of it answers NoSuchLifecycleConfiguration as S3 does.
func (f *S3) SetLifecycle(rules ...LifecycleRule) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lifecycle = rules
}

// readLifecycle answers GetBucketLifecycleConfiguration. Callers hold f.mu.
func (f *S3) readLifecycle(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	if len(f.lifecycle) == 0 {
		w.WriteHeader(http.StatusNotFound)
		xml.NewEncoder(w).Encode(struct {
			XMLName xml.Name `xml:"Error"`
			Code    string   `xml:"Code"`
		}{Code: "NoSuchLifecycleConfiguration"})
		return
	}

	type days struct {
		Days int `xml:"Days,omitempty"`
		// DaysAfterInitiation is the same age on the one action that names it differently.
		DaysAfterInitiation int `xml:"DaysAfterInitiation,omitempty"`
	}
	type rule struct {
		ID     string `xml:"ID"`
		Filter struct {
			Prefix string `xml:"Prefix"`
		} `xml:"Filter"`
		Status     string `xml:"Status"`
		Expiration *days  `xml:"Expiration"`
		Abort      *days  `xml:"AbortIncompleteMultipartUpload"`
	}
	result := struct {
		XMLName xml.Name `xml:"LifecycleConfiguration"`
		Rules   []rule   `xml:"Rule"`
	}{}
	for _, configured := range f.lifecycle {
		r := rule{ID: configured.ID, Status: "Enabled"}
		r.Filter.Prefix = configured.Prefix
		if configured.Disabled {
			r.Status = "Disabled"
		}
		switch configured.ExpireDays {
		case 0:
			r.Abort = &days{DaysAfterInitiation: abortUploadsAfter}
		default:
			r.Expiration = &days{Days: configured.ExpireDays}
		}
		result.Rules = append(result.Rules, r)
	}
	xml.NewEncoder(w).Encode(result)
}
