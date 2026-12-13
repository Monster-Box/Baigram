# 这里介绍了Baigram的开始

我们推荐您使用 4核心 16GB 256GB硬盘的机器部署Baigram，并且为存储S3单独购买服务（前往 Google Cloud，AWS等其他云厂商托管，如果您追求卓越性能，您还可以购买 MySQL 数据库服务）。

> 但是最低配置可以达到 1核心 2GB 30GB硬盘，这仅用于测试环境，并且您可能会很暴躁（go test或者编译时）。

> 您可以使用 aapanel (bt soft的国际版)快速部署，但是如果您追求卓越性能与安全，您也可以直接使用putty在命令行配置。

## 通过git来拉取Baigram

请执行命令在您的 putty（尽管部分IDC会提供webvnc，但是您无法复制信息！）

生产环境

```
git clone --depth 1 https://github.com/Monster-Box/Baigram.git
```

测试环境

```
git clone https://github.com/Monster-Box/Baigram.git
```

## 配置.env和安全防火墙

> 通过aapanel 软件安装的Redis没有密码！如果针对多node的同步，请在开放防火墙之前手动设置密码并妥善保存！

> 我们不推荐您开放过多的服务在公网上面，这非常危险！

.env的配置非常简单，每个都有对应的注释


---

## 环境要求

| 组件 | 要求 | 说明 |
|---|---|---|
| Go | 1.22+ | 构建用 |
| MySQL | 8.0+ | 必须，`utf8mb4` |
| Redis | 6+ | 必须，连接限流、验证码冷却 |
| MinIO / S3 | 可选 | 不配则本地磁盘存媒体 |
| ffmpeg | 可选 | 视频缩略图、GIF 转码，没有就自动降级 |
| Node.js | 18+ | 只有构建管理端前端时需要 |

---

## 首次部署

### 1. 建数据库

服务启动时库要先建好


### 2. 构建管理端前端

```bash
cd admin/vue
npm install
npm run build
```

### 3. GeoIP 国家/地区（可选）

```ini
GEOIP_DB=data/geoip/dbip-city-ipv4.mmdb,data/geoip/dbip-city-ipv6.mmdb
```

### 4. 启动

Windows：

```powershell
go build -o baigram.exe .
Start-Process -FilePath ".\baigram.exe" -WorkingDirectory "$PWD" `
  -RedirectStandardOutput "baigram.out.log" `
  -RedirectStandardError  "baigram.err.log"
```

Linux：

```bash
go build -o baigram .
nohup ./baigram >> baigram.out.log 2>&1 &
```





# 其他配套服务

运行在CloudFlare Pages上的服务器查询工具，您也可以部署在您的服务器上。

```
https://github.com/Monster-Box/Server_Worker
```

Baigram配套安卓客户端

```
https://github.com/Monster-Box/baigram_android
```

Baigram配置桌面客户端

```
https://github.com/Monster-Box/baigram_desktop
```

Baigram配套网页版客户端

```
https://github.com/Monster-Box/baigram_weba
```

Baigram网站源码

```
https://github.com/Monster-Box/baigram_website
```

Baigram配置IOS客户端

```
https://github.com/Monster-Box/baigram_ios
```