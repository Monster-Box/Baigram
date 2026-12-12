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


<!-- will be write -->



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