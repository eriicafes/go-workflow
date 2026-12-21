package postgresworld

import "github.com/eriicafes/go-workflow/worlds"

// keyList is the Postgres World's root key list scheme, as the SDK's
// Postgres World keys runs.
var keyList = worlds.EncryptionKeyList{World: "Postgres", Env: "WORKFLOW_POSTGRES_ENCRYPTION_KEYS", Label: "workflow-postgres"}

// encryptionKeyFunc returns the World's key function: config's
// EncryptionKeyFunc, a resolver of Config.EncryptionKeys, or else of the
// list in WORKFLOW_POSTGRES_ENCRYPTION_KEYS, or nil when none is set.
func encryptionKeyFunc(config Config) (worlds.EncryptionKeyFunc, error) {
	return keyList.KeyFunc(config.EncryptionKeys, config.EncryptionKeyFunc)
}
