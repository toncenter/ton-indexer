package observability

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type queryKey struct{}
type queryStart struct {
	at        time.Time
	operation string
}
type tracer struct {
	m    *Metrics
	pool string
}

func (m *Metrics) Tracer(pool string) pgx.QueryTracer {
	return tracer{m, bounded(pool, "service", "source", "state")}
}
func (t tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, queryKey{}, queryStart{time.Now(), sqlOperation(d.SQL)})
}
func (t tracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if s, ok := ctx.Value(queryKey{}).(queryStart); ok {
		t.m.sql.WithLabelValues(t.pool, s.operation, outcome(d.Err)).Observe(time.Since(s.at).Seconds())
	}
}
func (m *Metrics) Pool(pool string, p *pgxpool.Pool) {
	labels := prometheus.Labels{"pool": pool}
	r := prometheus.WrapRegistererWith(labels, m.registerer)
	// Pool statistics are in-memory; collection never acquires a DB connection.
	for name, read := range map[string]func() float64{
		"connections":          func() float64 { return float64(p.Stat().TotalConns()) },
		"acquired_connections": func() float64 { return float64(p.Stat().AcquiredConns()) },
		"max_connections":      func() float64 { return float64(p.Stat().MaxConns()) },
	} {
		r.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: prefix + "pool_" + name, Help: "PostgreSQL pool " + name + "."}, read))
	}
	for name, read := range map[string]func() float64{
		"acquire_seconds_total":   func() float64 { return p.Stat().AcquireDuration().Seconds() },
		"empty_acquires_total":    func() float64 { return float64(p.Stat().EmptyAcquireCount()) },
		"canceled_acquires_total": func() float64 { return float64(p.Stat().CanceledAcquireCount()) },
	} {
		r.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: prefix + "pool_" + name, Help: "PostgreSQL pool " + name + "."}, read))
	}
}
