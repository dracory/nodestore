package nodestore

// Node-RED typed-input abbreviations translated at the import/export
// boundary. Canonical flow data uses readable full-word values; Node-RED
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
// abbreviation to the canonical value. Unknown or already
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
// values belong to the typed-input value vocabulary. Property-scope
// selectors such as pt, propertyType, fieldType, msgKeyType, and
// seqKeyType are deliberately absent: their "msg" spelling names the
// message object scope and is not a typed-input abbreviation. The
// key-aware walk is required because ordinary payload text may
// legitimately be "string" or "number" and must not be translated.
var nodeREDValueTypeSelectorKeys = map[string]bool{
	"payloadType":    true,
	"valueType":      true,
	"value2Type":     true,
	"op1type":        true,
	"op2type":        true,
	"reduceInitType": true,
	"joinerType":     true,
	"vt":             true,
	"vt2":            true,
	"tot":            true,
	"fromt":          true,
}

// nodeREDPropertyScopeSelectorKeysByType lists the export-only repair
// keys for fields whose values select the message/flow/global property
// scope. Unlike typed-input keys, these are node-type specific: a generic
// key such as fieldType may mean something unrelated in another node.
var nodeREDPropertyScopeSelectorKeysByType = map[string][]string{
	"template": {"fieldType"},
	"change":   {"pt", "fieldType"},
	"switch":   {"pt", "propertyType"},
	"sort":     {"seqKeyType"},
	"join":     {"propertyType"},
}

func nodeREDExportValueTypeSelectorKeys(nodeType string) map[string]bool {
	keys := make(map[string]bool, len(nodeREDValueTypeSelectorKeys)+2)
	for key := range nodeREDValueTypeSelectorKeys {
		keys[key] = true
	}
	for _, key := range nodeREDPropertyScopeSelectorKeysByType[nodeType] {
		keys[key] = true
	}
	return keys
}

func translateNodeREDValueTypes(data map[string]any, translate func(string) string) {
	translateNodeREDValueTypesWithKeys(data, translate, nodeREDValueTypeSelectorKeys)
}

func translateNodeREDValueTypesForExport(data map[string]any, nodeType string) {
	translateNodeREDValueTypesWithKeys(data, CanonicalValueTypeToNodeRED, nodeREDExportValueTypeSelectorKeys(nodeType))
}

func translateNodeREDValueTypesWithKeys(data map[string]any, translate func(string) string, keys map[string]bool) {
	for key, value := range data {
		data[key] = translateNodeREDValueTypeValue(key, value, translate, keys)
	}
}

func translateNodeREDValueTypeValue(key string, value any, translate func(string) string, keys map[string]bool) any {
	if text, ok := value.(string); ok {
		if keys[key] {
			return translate(text)
		}
		return value
	}
	switch typed := value.(type) {
	case map[string]any:
		for childKey, childValue := range typed {
			typed[childKey] = translateNodeREDValueTypeValue(childKey, childValue, translate, keys)
		}
	case []any:
		for i, childValue := range typed {
			typed[i] = translateNodeREDValueTypeValue("", childValue, translate, keys)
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
