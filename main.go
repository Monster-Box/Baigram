package main

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Monster-Box/Baigram/gateway"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/rpc"
)

//读.env配置文件
func readEnv(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	out := make(map[string]string)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if k != "" {
			out[k] = v
		}
	}
	return out, sc.Err()//err
}
//main func
func main() {
	env, err := readEnv(".env")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Error("read .env", "err", err)
		os.Exit(1)
	}

	//os.Getenv
	get := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}

	host := get("HOST_IP", "127.0.0.1")//如果没用则127.0.0.1
	tcpPort := get("TCP_PORT", "9442")
	wssPort := get("WSS_PORT", "8080")
	testMode := get("TEST_MODE", "false")//默认不开启测试
	mePrefix := get("ME_PREFIX", "https://mepage.tv11.us/")
	mapboxToken := get("MAPBOX_TOKEN", "")

	//加载pem文件
	kr, err := mtp.LoadKeyring("server.key.pem")
	if err != nil {
		slog.Error("load keyring", "err", err)//如果有错误
		os.Exit(1)//立刻终止
	}

	dispatcher := rpc.NewDispatcher(nil)
	//load countries
	if err := rpc.LoadCountries("data/countries.json"); err != nil {
		slog.Warn("load countries", "err", err)//没有也不能崩溃，继续启动
	}
	rpc.SetMapboxToken(mapboxToken)//注入mapbox public token
	rpc.InitAnonAppConfig()//从生成的Go代码构建anon appconfig
	tcpNum, _ := strconv.Atoi(tcpPort)
	rpc.SetConfigOverride(host, tcpNum, testMode == "true" || testMode == "1")
	rpc.SetMePrefix(mePrefix)
	cfg := gateway.Config{
		TCPAddr: net.JoinHostPort(host, tcpPort),
		WSSAddr: net.JoinHostPort(host, wssPort),
		RPC:     dispatcher,
	}

	s := gateway.New(cfg, kr)
	if err := s.Start(); err != nil {
		slog.Error("gateway start", "err", err)
		os.Exit(1)
	}

	//打印日志
	slog.Info("baigram listening", "tcp", cfg.TCPAddr, "wss", cfg.WSSAddr, "test", testMode)

	stop := make(chan os.Signal, 1)//关闭信号
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)//timeout
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		slog.Error("bye", "err", err)//关闭打印日志
	}
}
