package database

import (
	"errors"
	"log"
	"os"

	"github.com/joho/godotenv"
)

func init() {
	if os.Getenv("GO_ENV") == "docker" {
		return
	}

	// 本地开发时加载 .env；Docker/CI 直接使用环境变量。
	// .env 不存在不算错误，避免测试或生产环境因缺少文件而崩溃。
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("加载 .env 失败: %v", err)
	}
}
