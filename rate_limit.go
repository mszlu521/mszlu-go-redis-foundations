package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

const fixedWindowScript = `
local count = redis.call('INCR', KEYS[1])
local ttl = redis.call('PTTL', KEYS[1])
if count == 1 or ttl < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  ttl = redis.call('PTTL', KEYS[1])
end
return {count, ttl}
`

type fixedWindowRateLimiter struct {
	client redis.UniversalClient
}

func (limiter fixedWindowRateLimiter) Increment(
	ctx context.Context,
	key string,
	window time.Duration,
) (int64, time.Duration, error) {
	if window < time.Millisecond {
		return 0, 0, fmt.Errorf("rate-limit window must be at least one millisecond")
	}
	value, err := limiter.client.Eval(
		ctx,
		fixedWindowScript,
		[]string{key},
		window.Milliseconds(),
	).Result()
	if err != nil {
		return 0, 0, err
	}
	values, ok := value.([]interface{})
	if !ok || len(values) != 2 {
		return 0, 0, fmt.Errorf("rate-limit script returned an unexpected value")
	}
	count, countOK := values[0].(int64)
	ttlMS, ttlOK := values[1].(int64)
	if !countOK || !ttlOK || count < 1 || ttlMS < 0 {
		return 0, 0, fmt.Errorf("rate-limit script returned invalid count or TTL")
	}
	return count, time.Duration(ttlMS) * time.Millisecond, nil
}

func taskCreateRateLimitMiddleware(
	client redis.UniversalClient,
	keyPrefix string,
	limit int64,
	window time.Duration,
) gin.HandlerFunc {
	limiter := fixedWindowRateLimiter{client: client}
	return func(c *gin.Context) {
		key := keyPrefix + c.ClientIP()
		count, ttl, err := limiter.Increment(c.Request.Context(), key, window)
		if err != nil {
			slog.Error("task create rate-limit check failed", "route", c.FullPath(), "method", c.Request.Method)
			c.JSON(503, gin.H{"error": "request limit is temporarily unavailable"})
			c.Abort()
			return
		}
		if count > limit {
			retryAfter := int64(math.Ceil(ttl.Seconds()))
			if retryAfter < 1 {
				retryAfter = 1
			}
			c.Header("Retry-After", strconv.FormatInt(retryAfter, 10))
			c.JSON(429, gin.H{"error": "task creation rate limit exceeded"})
			c.Abort()
			return
		}
		c.Next()
	}
}
