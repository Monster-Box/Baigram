package rpc
//auth key rpcs
func registerAuthHandlers(d *Dispatcher) {
	registerCountriesHandler(d)//国家列表
	registerConfigHandler(d)//help.getConfig
	registerAppConfigHandler(d)//help.getAppConfig
	//todo
}
