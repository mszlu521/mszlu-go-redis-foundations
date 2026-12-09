package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const maxRequestBytes = 1024

type Task struct {
	ID    uint   `json:"id" gorm:"primaryKey"`
	Title string `json:"title" gorm:"size:120;not null"`
	Done  bool   `json:"done" gorm:"not null;default:false"`
}

type TaskEvent struct {
	ID     uint   `json:"id" gorm:"primaryKey"`
	TaskID uint   `json:"taskId" gorm:"not null;uniqueIndex:ux_task_action"`
	Action string `json:"action" gorm:"size:32;not null;uniqueIndex:ux_task_action"`
	Task   Task   `json:"-" gorm:"foreignKey:TaskID;constraint:OnDelete:CASCADE"`
}

type taskPage struct {
	Items    []Task `json:"items"`
	Total    int64  `json:"total"`
	Page     int    `json:"page"`
	PageSize int    `json:"pageSize"`
}

type taskInput struct {
	Title string `json:"title" binding:"required,max=120"`
}

func main() {
	if err := run(); err != nil {
		slog.Error("server stopped", "reason", err.Error())
		os.Exit(1)
	}
}

func run() error {
	gin.SetMode(gin.ReleaseMode)
	db, err := openMySQLDatabase()
	if err != nil {
		return err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	cacheClient, err := newRedisClientFromEnvironment()
	if err != nil {
		return err
	}
	defer cacheClient.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:8080")
	if err != nil {
		return fmt.Errorf("listen on 127.0.0.1:8080 failed: %w", err)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(stop)
	limiter := taskCreateRateLimitMiddleware(
		cacheClient,
		"task:create:rate:",
		5,
		time.Minute,
	)
	router := newRouterWithTaskFlights(
		db,
		redisTaskDetailCache{client: cacheClient},
		&singleflight.Group{},
		limiter,
	)
	return serveUntilStopped(listener, router, stop, 5*time.Second)
}

type taskFlightGroup interface {
	DoChan(key string, fn func() (interface{}, error)) <-chan singleflight.Result
}

func newRouter(db *gorm.DB, cache taskDetailCache) *gin.Engine {
	return newRouterWithTaskFlights(db, cache, &singleflight.Group{})
}

func newRouterWithTaskFlights(
	db *gorm.DB,
	cache taskDetailCache,
	flights taskFlightGroup,
	rateLimit ...gin.HandlerFunc,
) *gin.Engine {
	router := gin.New()
	if err := router.SetTrustedProxies(nil); err != nil {
		panic("disable forwarded client IP headers: " + err.Error())
	}
	router.HandleMethodNotAllowed = true
	router.Use(gin.Recovery())
	router.Use(func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	router.NoMethod(func(c *gin.Context) {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	})
	router.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{"error": "route not found"})
	})
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	router.GET("/tasks", func(c *gin.Context) {
		page, pageSize, ok := parsePagination(c)
		if !ok {
			return
		}
		query := db.WithContext(c.Request.Context()).Model(&Task{})
		var total int64
		if err := query.Count(&total).Error; err != nil {
			databaseFailure(c, "could not load tasks")
			return
		}
		items := []Task{}
		if err := query.Order("id ASC").Limit(pageSize).Offset((page - 1) * pageSize).Find(&items).Error; err != nil {
			databaseFailure(c, "could not load tasks")
			return
		}
		c.JSON(http.StatusOK, taskPage{Items: items, Total: total, Page: page, PageSize: pageSize})
	})
	createHandlers := append([]gin.HandlerFunc(nil), rateLimit...)
	createHandlers = append(createHandlers, func(c *gin.Context) {
		var input taskInput
		decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBytes))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON body"})
			return
		}
		var extra any
		if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "request must contain one JSON object"})
			return
		}
		input.Title = strings.TrimSpace(input.Title)
		if err := binding.Validator.ValidateStruct(input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "title is required and must be at most 120 characters"})
			return
		}
		task := Task{Title: input.Title}
		err := db.WithContext(c.Request.Context()).Transaction(func(tx *gorm.DB) error {
			if err := tx.Create(&task).Error; err != nil {
				return err
			}
			return tx.Create(&TaskEvent{TaskID: task.ID, Action: "created"}).Error
		})
		if err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				c.JSON(http.StatusConflict, gin.H{"error": "task state conflict"})
				return
			}
			databaseFailure(c, "could not create task")
			return
		}
		if cache != nil {
			if encoded, err := json.Marshal(task); err == nil {
				if err := cache.Set(c.Request.Context(), taskDetailCacheKey(uint64(task.ID)), string(encoded), taskDetailCacheTTLWithJitter()); err != nil {
					slog.Warn("new task cache write failed", "task_id", task.ID, "route", c.FullPath())
				}
			}
			if err := cache.Delete(c.Request.Context(), taskNotFoundCacheKey(uint64(task.ID))); err != nil {
				slog.Warn("new task negative cache delete failed", "task_id", task.ID, "route", c.FullPath())
			}
		}
		c.JSON(http.StatusCreated, task)
	})
	router.POST("/tasks", createHandlers...)
	router.GET("/tasks/:id", func(c *gin.Context) {
		task, ok := findTask(c, db, cache, flights)
		if ok {
			c.JSON(http.StatusOK, task)
		}
	})
	router.PATCH("/tasks/:id/done", func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil || id == 0 {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		var task Task
		err = db.WithContext(c.Request.Context()).Transaction(func(tx *gorm.DB) error {
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&task, id).Error; err != nil {
				return err
			}
			if task.Done {
				return nil
			}
			updated := tx.Model(&Task{}).Where("id = ? AND done = ?", id, false).Update("done", true)
			if updated.Error != nil {
				return updated.Error
			}
			if updated.RowsAffected == 0 {
				return gorm.ErrRecordNotFound
			}
			if err := tx.Create(&TaskEvent{TaskID: uint(id), Action: "completed"}).Error; err != nil {
				return err
			}
			task.Done = true
			return nil
		})
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		if err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				c.JSON(http.StatusConflict, gin.H{"error": "task state conflict"})
				return
			}
			databaseFailure(c, "could not update task")
			return
		}
		if cache != nil {
			for _, key := range []string{taskDetailCacheKey(id), taskNotFoundCacheKey(id)} {
				if err := cache.Delete(c.Request.Context(), key); err != nil {
					slog.Error("task cache invalidation failed", "task_id", id, "route", c.FullPath())
					c.JSON(http.StatusServiceUnavailable, gin.H{
						"error": "task was updated in MySQL; retry the same completion request",
					})
					return
				}
			}
		}
		c.JSON(http.StatusOK, task)
	})
	return router
}

func parsePagination(c *gin.Context) (int, int, bool) {
	page, pageSize := 1, 10
	if raw := c.Query("page"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 10000 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "page must be between 1 and 10000"})
			return 0, 0, false
		}
		page = value
	}
	if raw := c.Query("pageSize"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 50 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "pageSize must be between 1 and 50"})
			return 0, 0, false
		}
		pageSize = value
	}
	return page, pageSize, true
}

func findTask(c *gin.Context, db *gorm.DB, cache taskDetailCache, flights taskFlightGroup) (Task, bool) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
		return Task{}, false
	}

	key := taskDetailCacheKey(id)
	missingKey := taskNotFoundCacheKey(id)
	ctx := c.Request.Context()
	route := c.FullPath()
	if cache != nil {
		cachedJSON, found, cacheErr := cache.Get(ctx, key)
		if cacheErr == nil && found {
			var cachedTask Task
			if err := json.Unmarshal([]byte(cachedJSON), &cachedTask); err == nil && cachedTask.ID == uint(id) {
				return cachedTask, true
			}
			slog.Warn("task cache value is invalid", "task_id", id, "route", c.FullPath())
		} else if cacheErr != nil {
			slog.Warn("task cache read failed", "task_id", id, "route", c.FullPath())
		}

		marker, found, cacheErr := cache.Get(ctx, missingKey)
		if cacheErr == nil && found && marker == taskNotFoundCacheValue {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return Task{}, false
		}
		if cacheErr != nil {
			slog.Warn("task negative cache read failed", "task_id", id, "route", c.FullPath())
		}
	}

	resultCh := flights.DoChan(key, func() (interface{}, error) {
		// 请求取消后，共享查询最多再运行 1.5 秒，避免第一个离开的客户端取消其他等待者的查询。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 1500*time.Millisecond)
		defer cancel()

		result, err := loadTaskFromDatabase(loadCtx, db, id)
		if err != nil {
			return nil, err
		}
		if !result.found {
			if cache != nil {
				if err := cache.Set(loadCtx, missingKey, taskNotFoundCacheValue, taskNotFoundCacheTTL); err != nil {
					slog.Warn("task negative cache write failed", "task_id", id, "route", route)
				}
			}
			return result, nil
		}

		if cache != nil {
			if encoded, err := json.Marshal(result.task); err == nil {
				if err := cache.Set(loadCtx, key, string(encoded), taskDetailCacheTTLWithJitter()); err != nil {
					slog.Warn("task cache write failed", "task_id", id, "route", route)
				}
			}
		}
		return result, nil
	})

	select {
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			c.JSON(http.StatusGatewayTimeout, gin.H{"error": "task lookup timed out"})
		}
		return Task{}, false
	case shared := <-resultCh:
		if shared.Err != nil {
			if errors.Is(shared.Err, context.DeadlineExceeded) {
				c.JSON(http.StatusGatewayTimeout, gin.H{"error": "task lookup timed out"})
			} else {
				databaseFailure(c, "could not load task")
			}
			return Task{}, false
		}
		result, ok := shared.Val.(taskLookupResult)
		if !ok {
			databaseFailure(c, "could not load task")
			return Task{}, false
		}
		if !result.found {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return Task{}, false
		}
		return result.task, true
	}
}

func databaseFailure(c *gin.Context, message string) {
	// No submitted title, raw SQL, raw URL or driver error enters this log.
	slog.Error("database operation failed", "operation", message, "route", c.FullPath(), "method", c.Request.Method)
	c.JSON(http.StatusInternalServerError, gin.H{"error": message})
}

type taskLookupResult struct {
	task  Task
	found bool
}

func loadTaskFromDatabase(ctx context.Context, db *gorm.DB, id uint64) (taskLookupResult, error) {
	var task Task
	err := db.WithContext(ctx).First(&task, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return taskLookupResult{found: false}, nil
	}
	if err != nil {
		return taskLookupResult{}, err
	}
	return taskLookupResult{task: task, found: true}, nil
}
