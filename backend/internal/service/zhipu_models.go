package service

// DefaultZhipuModelIDs 是 zhipu（智谱 PAYG，open.bigmodel.cn）公开的现行 GLM
// 文本模型目录，供 /v1/models 在账号尚未配置 model_mapping 时回退，以及面板
// 账号白名单预填，口径与前端 useModelWhitelist 的 zhipuModels 保持一致。
//
// 目录只说明「上游存在这个 SKU」，不代表每个账号都拿到 1311 权限；池内实际
// 只用 glm-5.4 与 glm-5.3-flash（2026-11-27 operator 定规，glm-5.3 永久退役）。
// 2026-12-05 补 glm-5.4：深线模型早已上线（V20 深度线），但目录一直停在 5.3，
// 面板与 /v1/models 都「看不到 glm-5.4」。
func DefaultZhipuModelIDs() []string {
	return []string{
		"glm-5.4",
		"glm-5.3",
		"glm-5.3-flash",
		"glm-5.2",
		"glm-5.1",
		"glm-5",
		"glm-5-turbo",
		"glm-4.7",
		"glm-4.7-flash",
		"glm-4.7-flashx",
		"glm-4.6",
		"glm-4.5",
		"glm-4.5-x",
		"glm-4.5-air",
		"glm-4.5-flash",
	}
}
