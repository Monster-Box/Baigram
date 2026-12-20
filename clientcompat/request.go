package clientcompat

import "github.com/gotd/td/layerx"

//在rpc分发前对来自特定客户端类别的请求进行适配
//若请求没有规范的目标Rewrite方法会返回ok=false
//然后则视为NOT_FOUND去回
type RequestRule interface {
	Name() string
	Match(p Profile, layer layerx.Layer, m *layerx.Mark) bool
	Rewrite(p Profile, layer layerx.Layer, t *layerx.Taken, has func(layerx.Sym) bool) (*layerx.Taken, bool, error)
}
