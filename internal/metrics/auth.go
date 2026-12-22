package metrics

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
)

// TLSCertExpiry is the expiry timestamp of one active TLS certificate.
type TLSCertExpiry struct {
	Certificate string
	NotAfter    time.Time
}

func (r *Registry) registerAuth() error {
	var err error
	if r.authFailures, err = r.reg.RegisterOsmiaAuthFailuresTotal(); err != nil {
		return fmt.Errorf("register osmia_auth_failures_total: %w", err)
	}
	if err := r.reg.RegisterOsmiaTlsCertificateExpiryTimestampSecondsFunc(func(add func(certificate string, n float64)) error {
		read := r.tlsExpiry.Load()
		if read == nil {
			return nil
		}
		for _, c := range (*read)() {
			add(c.Certificate, float64(c.NotAfter.Unix()))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_tls_certificate_expiry_timestamp_seconds: %w", err)
	}
	return nil
}

// AuthFailed increments osmia_auth_failures_total for cause.
func (r *Registry) AuthFailed(cause authfailures.Item) {
	if cause.Name() == "" {
		// Precondition: callers supply a defined authfailures.Item constant.
		panic("metrics.AuthFailed: auth failure cause is empty")
	}
	r.authFailures.Inc(cause.Name())
}

// ObserveTLSCertificateExpiry makes
// osmia_tls_certificate_expiry_timestamp_seconds report the certificates
// returned by read on each scrape.
func (r *Registry) ObserveTLSCertificateExpiry(read func() []TLSCertExpiry) {
	r.tlsExpiry.Store(&read)
}
