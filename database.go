package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"regexp"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	mysqlGorm "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var schemaName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

func mysqlConfigFromEnvironment() (*mysqlDriver.Config, error) {
	user, password := os.Getenv("DB_USER"), os.Getenv("DB_PASSWORD")
	database, address := os.Getenv("DB_NAME"), os.Getenv("DB_ADDR")
	if user == "" || password == "" || database == "" || address == "" {
		return nil, fmt.Errorf("set DB_USER, DB_PASSWORD, DB_NAME and DB_ADDR before starting the service")
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil || (host != "127.0.0.1" && host != "::1") {
		return nil, fmt.Errorf("DB_ADDR must point to a local MySQL listener")
	}
	if !schemaName.MatchString(database) {
		return nil, fmt.Errorf("DB_NAME may contain only letters, numbers and underscores")
	}
	config := mysqlDriver.NewConfig()
	config.User = user
	config.Passwd = password
	config.Net = "tcp"
	config.Addr = address
	config.DBName = database
	config.Params = map[string]string{"charset": "utf8mb4"}
	config.ParseTime = true
	config.Loc = time.UTC
	config.Timeout = 3 * time.Second
	config.ReadTimeout = 5 * time.Second
	config.WriteTimeout = 5 * time.Second
	return config, nil
}

func openMySQLDatabase() (*gorm.DB, error) {
	config, err := mysqlConfigFromEnvironment()
	if err != nil {
		return nil, err
	}
	return openMySQLWithConfig(config)
}

func openMySQLWithConfig(config *mysqlDriver.Config) (*gorm.DB, error) {
	db, err := gorm.Open(mysqlGorm.New(mysqlGorm.Config{DSN: config.FormatDSN()}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent), TranslateError: true,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to local MySQL failed")
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("open MySQL connection pool failed")
	}
	sqlDB.SetMaxOpenConns(5)
	sqlDB.SetMaxIdleConns(2)
	sqlDB.SetConnMaxLifetime(15 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("local MySQL is not reachable")
	}
	if err := db.WithContext(ctx).AutoMigrate(&Task{}, &TaskEvent{}); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("initialize task API schema failed")
	}
	return db, nil
}
