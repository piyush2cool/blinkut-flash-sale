package com.blinkut.common;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class FlashSaleAdmission {
    private static final Logger log = LoggerFactory.getLogger(FlashSaleAdmission.class);
    private static final long QUEUE_IDLE_TTL_US = 30_000_000L;

    static final DefaultRedisScript<List> ADMIT_SCRIPT = new DefaultRedisScript<>("""
            local now = redis.call('TIME')
            local now_us = now[1] * 1000000 + now[2]
            local rate_limit = tonumber(ARGV[1])
            local queue_limit = tonumber(ARGV[2])
            local user_id = ARGV[3]
            local wait_ttl_us = tonumber(ARGV[4])

            redis.call('ZREMRANGEBYSCORE', KEYS[2], 0, now_us - wait_ttl_us)

            local current_count = tonumber(redis.call('GET', KEYS[1]) or '0')
            local remaining = rate_limit - current_count
            local existing_score = redis.call('ZSCORE', KEYS[2], user_id)

            if existing_score == false and redis.call('ZCARD', KEYS[2]) == 0 and remaining > 0 then
              local count = redis.call('INCR', KEYS[1])
              if count == 1 then redis.call('EXPIRE', KEYS[1], 1) end
              return {1, 0}
            end

            if existing_score == false then
              if redis.call('ZCARD', KEYS[2]) >= queue_limit then
                return {0, -1}
              end
              redis.call('ZADD', KEYS[2], 'NX', now_us, user_id)
            end

            local rank = redis.call('ZRANK', KEYS[2], user_id)
            if remaining > 0 and rank ~= false and rank < remaining then
              redis.call('ZREM', KEYS[2], user_id)
              local count = redis.call('INCR', KEYS[1])
              if count == 1 then redis.call('EXPIRE', KEYS[1], 1) end
              return {1, 0}
            end

            return {0, (rank or 0) + 1}
            """, List.class);

    private final StringRedisTemplate redis;
    private final int requestsPerSecond;
    private final int queueLimit;

    public FlashSaleAdmission(
            StringRedisTemplate redis,
            @Value("${app.rate-limit-per-second}") int requestsPerSecond,
            @Value("${app.waiting-room-limit}") int queueLimit) {
        this.redis = redis;
        this.requestsPerSecond = requestsPerSecond;
        this.queueLimit = queueLimit;
    }

    public void admit(String storeId, String productId, String userId) {
        String bucket = rateKey(storeId, productId);
        String queue = queueKey(storeId, productId);
        List<?> result = redis.execute(
                ADMIT_SCRIPT, List.of(bucket, queue),
                Integer.toString(requestsPerSecond),
                Integer.toString(queueLimit),
                userId,
                Long.toString(QUEUE_IDLE_TTL_US));
        if (result == null || result.size() < 2) {
            throw new IllegalStateException("Waiting-room admission returned no result");
        }
        long admitted = ((Number) result.get(0)).longValue();
        if (admitted != 1) {
            long position = ((Number) result.get(1)).longValue();
            throw new DomainException(HttpStatus.TOO_MANY_REQUESTS,
                    position < 0 ? "waiting room is full" : "product is in the flash-sale waiting room");
        }
    }

    public void reset(String storeId, String productId) {
        try {
            redis.delete(List.of(rateKey(storeId, productId), queueKey(storeId, productId)));
        } catch (RuntimeException exception) {
            log.warn("Could not clear Redis admission state store={} product={}",
                    storeId, productId, exception);
        }
    }

    private static String rateKey(String storeId, String productId) {
        return "admission:rate:" + storeId + ":" + productId;
    }

    private static String queueKey(String storeId, String productId) {
        return "admission:queue:" + storeId + ":" + productId;
    }
}
