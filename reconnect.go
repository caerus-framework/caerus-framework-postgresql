package cf_postgres

import (
	"context"
	"math/rand/v2"
	"time"

	cf_logs "github.com/caerus-framework/caerus-framework-logs"
)

const (
	reconnectInitial = 500 * time.Millisecond
	reconnectMax     = 30 * time.Second
	reconnectHealthy = 5 * time.Second
)

func (c *CFPostgres) startReconnectLocked() {
	if !c.degradedMode || c.reconnectCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.reconnectCancel = cancel
	c.reconnectWG.Add(1)
	go func() {
		defer c.reconnectWG.Done()
		c.reconnectLoop(ctx)
	}()
}

func (c *CFPostgres) reconnectLoop(ctx context.Context) {
	delay := reconnectInitial
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay + reconnectJitter(delay)):
		}
		if c.reconnectOnce() {
			delay = reconnectHealthy
			continue
		}
		delay *= 2
		if delay > reconnectMax {
			delay = reconnectMax
		}
	}
}

func reconnectJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(d/4) + 1))
}

// reconnectOnce runs one iteration of the degraded-mode reconnect loop. It
// pings the current pool and, when that fails, builds a replacement. Both the
// ping and the dial happen without holding mu (see reloadMu): this loop ticks
// every few seconds even while the database is healthy, so holding mu here
// would stall every Pool() caller for up to pingTimeout on each tick.
func (c *CFPostgres) reconnectOnce() bool {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	c.mu.RLock()
	initDone := c.initDone.Load()
	pool := c.pool
	poolCfg := c.poolConfig
	degrade, healthDegraded := c.degradedMode, c.healthWhenDegraded
	c.mu.RUnlock()
	if !initDone {
		return false
	}
	if pool != nil {
		pingCtx, cancel := context.WithTimeout(context.Background(), c.pingTimeout)
		err := pool.Ping(pingCtx)
		cancel()
		if err == nil {
			c.liveConnected.Store(true)
			c.degradedUnreachable.Store(false)
			return true
		}
		c.liveConnected.Store(false)
		c.degradedUnreachable.Store(true)
	}
	if poolCfg == nil {
		return false
	}
	newPool, err := c.buildPool(poolCfg)
	if err != nil {
		c.logger.Error("cf_postgres: reconnect failed", "err", err)
		return false
	}
	old, ok := c.installPool(newPool, poolCfg, degrade, healthDegraded)
	if !ok {
		newPool.Close() // shut down while we were dialing
		return false
	}
	c.retirePool(old)
	c.logger.Info("cf_postgres: reconnected",
		"host", poolCfg.ConnConfig.Host,
		"port", poolCfg.ConnConfig.Port,
		cf_logs.SecretSet("password", poolCfg.ConnConfig.Password),
	)
	return true
}
