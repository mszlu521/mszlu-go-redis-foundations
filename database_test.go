package main

import "testing"

func setMySQLTestEnvironment(t *testing.T, address, database string) {
	t.Helper()
	t.Setenv("DB_USER", "task_lab")
	t.Setenv("DB_PASSWORD", "local-only-test-password")
	t.Setenv("DB_NAME", database)
	t.Setenv("DB_ADDR", address)
}

func TestMySQLConfigurationRequiresAllCredentials(t *testing.T) {
	for _, name := range []string{"DB_USER", "DB_PASSWORD", "DB_NAME", "DB_ADDR"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DB_USER", "task_lab")
			t.Setenv("DB_PASSWORD", "local-only-test-password")
			t.Setenv("DB_NAME", "mszlu_task_api_lab")
			t.Setenv("DB_ADDR", "127.0.0.1:3306")
			t.Setenv(name, "")
			if _, err := mysqlConfigFromEnvironment(); err == nil {
				t.Fatal("missing credential was accepted")
			}
		})
	}
}

func TestMySQLConfigurationRejectsRemoteHostAndUnsafeSchema(t *testing.T) {
	setMySQLTestEnvironment(t, "db.example.invalid:3306", "mszlu_task_api_lab")
	if _, err := mysqlConfigFromEnvironment(); err == nil {
		t.Fatal("remote database host was accepted")
	}
	setMySQLTestEnvironment(t, "127.0.0.1:3306", "lab;DROP_DATABASE")
	if _, err := mysqlConfigFromEnvironment(); err == nil {
		t.Fatal("schema name with SQL punctuation was accepted")
	}
}

func TestMySQLConfigurationBuildsLocalUTF8DSN(t *testing.T) {
	setMySQLTestEnvironment(t, "127.0.0.1:13308", "mszlu_task_api_lab")
	config, err := mysqlConfigFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	if config.DBName != "mszlu_task_api_lab" || !config.ParseTime || !config.AllowNativePasswords || config.Params["charset"] != "utf8mb4" {
		t.Fatalf("unexpected MySQL configuration: %+v", config)
	}
}
