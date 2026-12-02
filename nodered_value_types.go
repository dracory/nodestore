package nodestore

// Node-RED typed-input abbreviations translated at the import/export
// boundary. goflow flow data uses readable canonical values; Node-RED
// flow JSON uses these legacy wire tokens.
var nodeREDValueTypeToCanonical = map[string]string{
	"str":  "string",
	"num":  "number",
	"bool": "boolean",
	"msg":  "message",
	"env":  "environment",
	"bin":  "binary",
	"re":   "regex",
}

var canonicalValueTypeToNodeRED = map[string]string{
	"string":      "str",
	"number":      "num",
	"boolean":     "bool",
	"message":     "msg",
	"environment": "env",
	"binary":      "bin",
	"regex":       "re",
}

// NodeREDValueTypeToCanonical maps a legacy Node-RED typed-input
// abbreviation to goflow's canonical value. Unknown or already
// canonical values pass through unchanged.
func NodeREDValueTypeToCanonical(value string) string {
	if canonical, ok := nodeREDValueTypeToCanonical[value]; ok {
		return canonical
	}
	return value
}

// CanonicalValueTypeToNodeRED maps a canonical typed-input value to
// Node-RED's serialized abbreviation. Unknown or already abbreviated
// values pass through unchanged.
func CanonicalValueTypeToNodeRED(value string) string {
	if wire, ok := canonicalValueTypeToNodeRED[value]; ok {
		return wire
	}
	return value
}

// nodeREDValueTypeSelectorKeys are configuration keys whose string
// values belong to the typed-input vocabulary. The key-aware walk is
// required because ordinary payload text may legitimately be "string"
// or "number" and must not be translated.
var nodeREDValueTypeSelectorKeys = map[string]bool{
	"payloadType":    true,
	"propertyType":   true,
	"fieldType":      true,
	"valueType":      true,
	"value2Type":     true,
	"op1type":        true,
	"op2type":        true,
	"reduceInitType": true,
	"joinerType":     true,
	"msgKeyType":     true,
	"seqKeyType":     true,
	"pt":             true,
	"vt":             true,
	"vt2":            true,
	"tot":            true,
	"fromt":          true,
}

func translateNodeREDValueTypes(data map[string]any, translate func(string) string) {
	for key, value := range data {
		data[key] = translateNodeREDValueTypeValue(key, value, translate)
	}
}

func translateNodeREDValueTypeValue(key string, value any, translate func(string) string) any {
	if text, ok := value.(string); ok {
		if nodeREDValueTypeSelectorKeys[key] {
			return translate(text)
		}
		return value
	}
	switch typed := value.(type) {
	case map[string]any:
		for childKey, childValue := range typed {
			typed[childKey] = translateNodeREDValueTypeValue(childKey, childValue, translate)
		}
	case []any:
		for i, childValue := range typed {
			typed[i] = translateNodeREDValueTypeValue("", childValue, translate)
		}
	}
	return value
}

func deepCopyNodeData(data map[string]any) map[string]any {
	out := make(map[string]any, len(data))
	for key, value := range data {
		out[key] = deepCopyNodeDataValue(value)
	}
	return out
}

func deepCopyNodeDataValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, child := range typed {
			out[key] = deepCopyNodeDataValue(child)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, child := range typed {
			out[i] = deepCopyNodeDataValue(child)
		}
		return out
	default:
		return value
	}
}
