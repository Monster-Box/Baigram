package clientcompat

import "github.com/gotd/td/layerx"

//规则器
type ResultRule interface {
	Name() string
	Match(p Profile, m *layerx.Mark, out layerx.Out) bool
	Rewrite(p Profile, m *layerx.Mark, out layerx.Out) (layerx.Out, error)
}
