package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/server"
	"github.com/marcioapm/lux/internal/spec"
)

const goodRegistry = `
[registry]
provider = "ecr"
host = "123456789012.dkr.ecr.eu-west-1.amazonaws.com"
[registry.ecr]
region = "eu-west-1"
pull_role_arn = "arn:aws:iam::123456789012:role/lux-registry-pull"
[[registry.grants]]
owner = "acme"
[[registry.grants]]
owner = "team.b"
tenants = ["ten_1", "ten_2"]
`

var registryEnv = []string{"LUX_REGISTRY_PROVIDER", "LUX_REGISTRY_HOST", "LUX_REGISTRY_ECR_REGION", "LUX_REGISTRY_ECR_PULL_ROLE_ARN",
	"LUX_REGISTRY_GRANTS", "LUX_REGISTRY_INTEGRATIONS", "LUX_REGISTRY_REGION", "LUX_REGISTRY_PULL_ROLE_ARN"}

func registryEnvClear(t *testing.T) {
	t.Helper()
	for _, k := range registryEnv {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
}

// [registry]: absent is off; a good section reaches the server with its
// provider's token source and tenants defaulting to every tenant; the
// environment overrides the file.
func TestRegistryConfig(t *testing.T) {
	registryEnvClear(t)
	path := filepath.Join(t.TempDir(), "luxd.toml")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("")
	c, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.registryConfig(); !reflect.DeepEqual(got, server.RegistryConfig{}) {
		t.Fatalf("absent section: %+v, want off", got)
	}

	write(goodRegistry)
	if c, err = loadConfig(path); err != nil {
		t.Fatal(err)
	}
	want := server.RegistryConfig{Host: "123456789012.dkr.ecr.eu-west-1.amazonaws.com",
		Grants: []server.RegistryGrant{{Owner: "acme", Tenants: []string{"*"}}, {Owner: "team.b", Tenants: []string{"ten_1", "ten_2"}}},
		Source: server.NewECRSource(server.ECRConfig{Region: "eu-west-1", PullRoleARN: "arn:aws:iam::123456789012:role/lux-registry-pull"})}
	if got := c.registryConfig(); !reflect.DeepEqual(got, want) {
		t.Fatalf("file:\n%+v\nwant\n%+v", got, want)
	}

	t.Setenv("LUX_REGISTRY_HOST", "210987654321.dkr.ecr.us-east-2.amazonaws.com")
	t.Setenv("LUX_REGISTRY_ECR_REGION", "us-east-2")
	t.Setenv("LUX_REGISTRY_ECR_PULL_ROLE_ARN", "arn:aws-us-gov:iam::210987654321:role/other")
	t.Setenv("LUX_REGISTRY_GRANTS", `[{"owner":"envowner","tenants":["ten_9"]}]`)
	if c, err = loadConfig(path); err != nil {
		t.Fatal(err)
	}
	want = server.RegistryConfig{Host: "210987654321.dkr.ecr.us-east-2.amazonaws.com",
		Grants: []server.RegistryGrant{{Owner: "envowner", Tenants: []string{"ten_9"}}},
		Source: server.NewECRSource(server.ECRConfig{Region: "us-east-2", PullRoleARN: "arn:aws-us-gov:iam::210987654321:role/other"})}
	if got := c.registryConfig(); !reflect.DeepEqual(got, want) {
		t.Fatalf("env over file:\n%+v\nwant\n%+v", got, want)
	}

	// The environment alone turns it on.
	write("")
	t.Setenv("LUX_REGISTRY_PROVIDER", "ecr")
	if c, err = loadConfig(path); err != nil {
		t.Fatal(err)
	}
	if got := c.registryConfig(); !reflect.DeepEqual(got, want) {
		t.Fatalf("env only:\n%+v\nwant\n%+v", got, want)
	}
}

// Each invalid setting is refused at startup, naming it.
func TestRegistryConfigInvalid(t *testing.T) {
	registryEnvClear(t)
	path := filepath.Join(t.TempDir(), "luxd.toml")
	sub := func(old, new string) string {
		if !strings.Contains(goodRegistry, old) {
			t.Fatalf("fixture lacks %q", old)
		}
		return strings.Replace(goodRegistry, old, new, 1)
	}
	noECR := sub("[registry.ecr]\nregion = \"eu-west-1\"\npull_role_arn = \"arn:aws:iam::123456789012:role/lux-registry-pull\"\n", "")
	for name, bad := range map[string]struct{ file, env, want string }{
		// The provider.
		"provider missing":   {sub(`provider = "ecr"`, ``), "", "registry.provider (LUX_REGISTRY_PROVIDER) is required"},
		"provider unknown":   {sub(`provider = "ecr"`, `provider = "ghcr"`), "", `registry.provider (LUX_REGISTRY_PROVIDER) "ghcr": unknown; want one of ecr`},
		"env provider":       {goodRegistry, "LUX_REGISTRY_PROVIDER=gar", `registry.provider (LUX_REGISTRY_PROVIDER) "gar": unknown`},
		"ecr section absent": {noECR, "", "registry.ecr is required for provider ecr"},
		"ecr section extra":  {sub(`provider = "ecr"`, `provider = "acr"`), "", `registry.ecr (LUX_REGISTRY_ECR_*) is set, but registry.provider is "acr"`},
		"ecr only, no provider": {"[registry.ecr]\nregion = \"eu-west-1\"\n", "",
			"registry.provider (LUX_REGISTRY_PROVIDER) is required"},
		"other provider section": {goodRegistry + "[registry.ghcr]\napp_id = 1\n", "", "registry.ghcr"},
		// Keys that moved under [registry.ecr]: refused, with their new place.
		"flat region": {sub("host = \"123456789012.dkr.ecr.eu-west-1.amazonaws.com\"\n", "host = \"123456789012.dkr.ecr.eu-west-1.amazonaws.com\"\nregion = \"eu-west-1\"\n"), "",
			"registry.region is not read: set registry.ecr.region (LUX_REGISTRY_ECR_REGION) instead"},
		"flat role": {sub("host = \"123456789012.dkr.ecr.eu-west-1.amazonaws.com\"\n", "host = \"123456789012.dkr.ecr.eu-west-1.amazonaws.com\"\npull_role_arn = \"arn:aws:iam::123456789012:role/r\"\n"), "",
			"registry.pull_role_arn is not read: set registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN) instead"},
		"flat env region": {goodRegistry, "LUX_REGISTRY_REGION=eu-west-1", "LUX_REGISTRY_REGION is not read: set registry.ecr.region (LUX_REGISTRY_ECR_REGION) instead"},
		"flat env role": {goodRegistry, "LUX_REGISTRY_PULL_ROLE_ARN=arn:aws:iam::123456789012:role/r",
			"LUX_REGISTRY_PULL_ROLE_ARN is not read: set registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN) instead"},
		// The host, generic then ECR's.
		"host with scheme":   {sub(`host = "123456789012.`, `host = "https://123456789012.`), "", "registry.host (LUX_REGISTRY_HOST) \"https://"},
		"host with path":     {sub(`eu-west-1.amazonaws.com"`, `eu-west-1.amazonaws.com/acme"`), "", "registry.host"},
		"host not ECR":       {sub(`host = "123456789012.dkr.ecr.eu-west-1.amazonaws.com"`, `host = "ghcr.io"`), "", "provider ecr wants <account>.dkr.ecr.<region>.amazonaws.com"},
		"short account":      {sub(`host = "123456789012.`, `host = "12345.`), "", "registry.host"},
		"no host":            {sub("host = \"123456789012.dkr.ecr.eu-west-1.amazonaws.com\"\n", ""), "", "registry.host (LUX_REGISTRY_HOST) is required"},
		"region missing":     {sub(`region = "eu-west-1"`, ``), "", "registry.ecr.region (LUX_REGISTRY_ECR_REGION) is required"},
		"region mismatch":    {sub(`region = "eu-west-1"`, `region = "us-east-1"`), "", "registry.ecr.region (LUX_REGISTRY_ECR_REGION) \"us-east-1\": registry.host is in eu-west-1"},
		"env region":         {goodRegistry, "LUX_REGISTRY_ECR_REGION=us-east-1", "registry.ecr.region (LUX_REGISTRY_ECR_REGION) \"us-east-1\""},
		"arn shape":          {sub(`arn:aws:iam::123456789012:role/lux-registry-pull`, `lux-registry-pull`), "", "registry.ecr.pull_role_arn"},
		"pull role missing":  {sub("pull_role_arn = \"arn:aws:iam::123456789012:role/lux-registry-pull\"\n", ""), "", "registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN) \"\""},
		"arn not a role":     {sub(`:role/lux-registry-pull`, `:user/lux`), "", "registry.ecr.pull_role_arn"},
		"env arn":            {goodRegistry, "LUX_REGISTRY_ECR_PULL_ROLE_ARN=nope", "registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN) \"nope\""},
		"owner uppercase":    {sub(`owner = "acme"`, `owner = "Acme"`), "", "registry.grants[0].owner"},
		"owner slash":        {sub(`owner = "acme"`, `owner = "acme/x"`), "", "registry.grants[0].owner"},
		"owner empty":        {sub(`owner = "acme"`, `owner = ""`), "", "registry.grants[0].owner"},
		"owner too long":     {sub(`owner = "acme"`, `owner = "`+strings.Repeat("a", 51)+`"`), "", "registry.grants[0].owner \"" + strings.Repeat("a", 51) + "\": provider ecr allows at most 50"},
		"duplicate owner":    {sub(`owner = "team.b"`, `owner = "acme"`), "", `registry.grants[1].owner "acme": duplicate`},
		"empty tenants":      {sub(`tenants = ["ten_1", "ten_2"]`, `tenants = []`), "", "registry.grants[1].tenants"},
		"blank tenant":       {sub(`tenants = ["ten_1", "ten_2"]`, `tenants = [" "]`), "", "registry.grants[1].tenants"},
		"no grants":          {strings.Split(goodRegistry, "[[registry.grants]]")[0], "", "registry.grants"},
		"unknown key":        {sub(`provider = "ecr"`, "provider = \"ecr\"\nrole = \"x\""), "", "registry.role"},
		"env host":           {goodRegistry, "LUX_REGISTRY_HOST=quay.io", "registry.host"},
		"env grants json":    {goodRegistry, "LUX_REGISTRY_GRANTS=acme", "LUX_REGISTRY_GRANTS"},
		"env grants unknown": {goodRegistry, `LUX_REGISTRY_GRANTS=[{"owner":"a","team":"x"}]`, "LUX_REGISTRY_GRANTS"},
		"env grants owner":   {goodRegistry, `LUX_REGISTRY_GRANTS=[{"owner":"A B"}]`, "registry.grants[0].owner"},
	} {
		t.Run(name, func(t *testing.T) {
			registryEnvClear(t)
			if err := os.WriteFile(path, []byte(bad.file), 0o600); err != nil {
				t.Fatal(err)
			}
			if bad.env != "" {
				k, v, _ := strings.Cut(bad.env, "=")
				t.Setenv(k, v)
			}
			if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("error %v, want it to name %q", err, bad.want)
			}
		})
	}
}

// The host check is generic: any registry host[:port] passes it, so only
// the provider's own check refuses a non-ECR host for provider ecr.
func TestRegistryHostGeneric(t *testing.T) {
	registryEnvClear(t)
	path := filepath.Join(t.TempDir(), "luxd.toml")
	for host, generic := range map[string]bool{
		"ghcr.io": true, "registry.example.com:5000": true, "10.0.0.5:5000": true,
		"https://ghcr.io": false, "ghcr.io/acme": false, "GHCR.IO": false, "localhost:5000": false,
	} {
		file := strings.Replace(goodRegistry, `host = "123456789012.dkr.ecr.eu-west-1.amazonaws.com"`, `host = "`+host+`"`, 1)
		if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := loadConfig(path)
		if err == nil {
			t.Fatalf("%s accepted for provider ecr", host)
		}
		genericErr := strings.Contains(err.Error(), "want a registry host with an optional port")
		ecrErr := strings.Contains(err.Error(), "provider ecr wants")
		if genericErr == generic || !ecrErr {
			t.Errorf("%s: %v; want the generic check to %s and ECR's to refuse", host, err, map[bool]string{true: "pass", false: "refuse"}[generic])
		}
	}
}

const goodIntegrations = `
[registry.integrations.lux-gha]
service_account_id = "sa_gha"
repo_prefix = "lux-gha/acme"
read = ["base/*", "widgets/*", "widgets/app"]
push = ["widgets/*"]
container_role_arn = "arn:aws:iam::123456789012:role/lux-registry-container"
[registry.integrations.dude]
service_account_id = "sa_dude"
repo_prefix = "dude"
read = []
push = []
container_role_arn = "arn:aws:iam::123456789012:role/lux-registry-container"
`

// [registry.integrations]: each reaches the server keyed by its service
// account, its ceiling canonical, with [registry.ecr]'s region.
func TestRegistryIntegrationsConfig(t *testing.T) {
	registryEnvClear(t)
	path := filepath.Join(t.TempDir(), "luxd.toml")
	if err := os.WriteFile(path, []byte(goodRegistry+goodIntegrations), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	got := c.registryConfig()
	want := []server.RegistryIntegration{
		{Name: "dude", ServiceAccountID: "sa_dude", RepoPrefix: "dude", ContainerRoleARN: "arn:aws:iam::123456789012:role/lux-registry-container",
			Ceiling: spec.RegistryAccess{Read: []string{}, Push: []string{}}},
		{Name: "lux-gha", ServiceAccountID: "sa_gha", RepoPrefix: "lux-gha/acme", ContainerRoleARN: "arn:aws:iam::123456789012:role/lux-registry-container",
			Ceiling: spec.RegistryAccess{Read: []string{"base/*", "widgets/*"}, Push: []string{"widgets/*"}}},
	}
	if got.Region != "eu-west-1" || !reflect.DeepEqual(got.Integrations, want) {
		t.Fatalf("integrations %q %+v", got.Region, got.Integrations)
	}
	t.Setenv("LUX_REGISTRY_INTEGRATIONS", `{"x":{"service_account_id":"sa_x","repo_prefix":"x","read":["a"],"push":[],"container_role_arn":"arn:aws:iam::123456789012:role/r"}}`)
	if c, err = loadConfig(path); err != nil {
		t.Fatal(err)
	}
	if got := c.registryConfig().Integrations; len(got) != 1 || got[0].Name != "x" || got[0].ServiceAccountID != "sa_x" {
		t.Fatalf("env: %+v", got)
	}
}

// Ceilings alone need only the provider, host and region: no grant, no
// pull role, and pull credentials stay off (no host, no token source),
// as with no [registry] at all.
func TestRegistryIntegrationsWithoutGrants(t *testing.T) {
	registryEnvClear(t)
	path := filepath.Join(t.TempDir(), "luxd.toml")
	const ceilingsOnly = `
[registry]
provider = "ecr"
host = "123456789012.dkr.ecr.eu-west-1.amazonaws.com"
[registry.ecr]
region = "eu-west-1"
`
	if err := os.WriteFile(path, []byte(ceilingsOnly+goodIntegrations), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	got := c.registryConfig()
	if got.Host != "" || got.Source != nil || got.Grants != nil {
		t.Fatalf("pull credentials on without grants: %+v", got)
	}
	if got.Region != "eu-west-1" || len(got.Integrations) != 2 || got.IntegrationHost != "123456789012.dkr.ecr.eu-west-1.amazonaws.com" || got.AccessSource == nil {
		t.Fatalf("integrations %q %+v", got.Region, got.Integrations)
	}

	// With grants too, the pull side is exactly as without integrations.
	if err := os.WriteFile(path, []byte(goodRegistry+goodIntegrations), 0o600); err != nil {
		t.Fatal(err)
	}
	if c, err = loadConfig(path); err != nil {
		t.Fatal(err)
	}
	got = c.registryConfig()
	want := server.RegistryConfig{Host: "123456789012.dkr.ecr.eu-west-1.amazonaws.com",
		Grants: []server.RegistryGrant{{Owner: "acme", Tenants: []string{"*"}}, {Owner: "team.b", Tenants: []string{"ten_1", "ten_2"}}},
		Source: server.NewECRSource(server.ECRConfig{Region: "eu-west-1", PullRoleARN: "arn:aws:iam::123456789012:role/lux-registry-pull"}),
		Region: "eu-west-1", Integrations: got.Integrations,
		IntegrationHost: "123456789012.dkr.ecr.eu-west-1.amazonaws.com", AccessSource: server.NewECRAccessSource("eu-west-1")}
	if len(got.Integrations) != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("with grants:\n%+v\nwant\n%+v", got, want)
	}

	for name, bad := range map[string]struct{ file, want string }{
		"no region":              {strings.Replace(ceilingsOnly, "[registry.ecr]\nregion = \"eu-west-1\"\n", "", 1) + goodIntegrations, "registry.ecr is required for provider ecr: [registry.ecr] region"},
		"region mismatch":        {strings.Replace(ceilingsOnly, `region = "eu-west-1"`, `region = "us-east-1"`, 1) + goodIntegrations, `registry.ecr.region (LUX_REGISTRY_ECR_REGION) "us-east-1"`},
		"grants, no pull role":   {ceilingsOnly + "[[registry.grants]]\nowner = \"acme\"\n" + goodIntegrations, "registry.ecr.pull_role_arn"},
		"grants, no role or ecr": {strings.Replace(ceilingsOnly, "[registry.ecr]\nregion = \"eu-west-1\"\n", "", 1) + "[[registry.grants]]\nowner = \"acme\"\n" + goodIntegrations, "[registry.ecr] region and pull_role_arn"},
	} {
		if err := os.WriteFile(path, []byte(bad.file), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%s: error %v, want it to name %q", name, err, bad.want)
		}
	}
}

// Each bad integration setting is a startup error naming its key.
func TestRegistryIntegrationsInvalid(t *testing.T) {
	path := filepath.Join(t.TempDir(), "luxd.toml")
	good := goodRegistry + goodIntegrations
	sub := func(old, new string) string {
		if !strings.Contains(good, old) {
			t.Fatalf("fixture lacks %q", old)
		}
		return strings.Replace(good, old, new, 1)
	}
	for name, bad := range map[string]struct{ file, env, want string }{
		"no account":         {sub(`service_account_id = "sa_gha"`, ``), "", `registry.integrations.lux-gha.service_account_id ""`},
		"not an account id":  {sub(`"sa_gha"`, `"gha-bot"`), "", `registry.integrations.lux-gha.service_account_id "gha-bot"`},
		"duplicate account":  {sub(`"sa_dude"`, `"sa_gha"`), "", `service_account_id "sa_gha": already registry.integrations.`},
		"prefix wildcard":    {sub(`repo_prefix = "dude"`, `repo_prefix = "dude/*"`), "", `registry.integrations.dude.repo_prefix "dude/*"`},
		"prefix slash":       {sub(`repo_prefix = "dude"`, `repo_prefix = "/dude"`), "", `registry.integrations.dude.repo_prefix "/dude"`},
		"prefix upper":       {sub(`repo_prefix = "dude"`, `repo_prefix = "Dude"`), "", `registry.integrations.dude.repo_prefix "Dude"`},
		"bad read":           {sub(`"base/*"`, `"Base/*"`), "", `registry.integrations.lux-gha.read[0] "Base/*"`},
		"bad push":           {sub(`push = ["widgets/*"]`, `push = ["widgets/**"]`), "", `registry.integrations.lux-gha.push[0] "widgets/**"`},
		"push outside read":  {sub(`push = ["widgets/*"]`, `push = ["other/*"]`), "", `registry.integrations.lux-gha.push "other/*": not within`},
		"read missing":       {sub("read = []\n", ""), "", "registry.integrations.dude.read is required"},
		"push missing":       {sub("push = []\n", ""), "", "registry.integrations.dude.push is required"},
		"too many":           {sub(`read = []`, `read = [`+strings.Repeat(`"a",`, 33)+`]`), "", "registry.integrations.dude.read: 33 entries, at most 32"},
		"role shape":         {sub(`container_role_arn = "arn:aws:iam::123456789012:role/lux-registry-container"`+"\n[registry.integrations.dude]", `container_role_arn = "lux"`+"\n[registry.integrations.dude]"), "", `registry.integrations.lux-gha.container_role_arn "lux"`},
		"role other account": {sub(`container_role_arn = "arn:aws:iam::123456789012:role/lux-registry-container"`+"\n[registry.integrations.dude]", `container_role_arn = "arn:aws:iam::999999999999:role/r"`+"\n[registry.integrations.dude]"), "", "its account is not registry.host's"},
		"role partition":     {sub(`container_role_arn = "arn:aws:iam::123456789012:role/lux-registry-container"`+"\n[registry.integrations.dude]", `container_role_arn = "arn:aws-cn:iam::123456789012:role/r"`+"\n[registry.integrations.dude]"), "", "registry.integrations.lux-gha.container_role_arn"},
		"name":               {sub(`[registry.integrations.dude]`, `[registry.integrations.Dude]`), "", "registry.integrations.Dude: the name"},
		// In the file a dot nests a table; in the environment it is a name.
		"name with a dot": {goodRegistry, `LUX_REGISTRY_INTEGRATIONS={"a.b":{"service_account_id":"sa_x","repo_prefix":"x","read":[],"push":[],"container_role_arn":"arn:aws:iam::123456789012:role/r"}}`,
			"registry.integrations.a.b: the name: want lowercase letters, digits, '_' or '-'"},
		"china partition": {strings.NewReplacer(`eu-west-1.amazonaws.com"`, `cn-north-1.amazonaws.com.cn"`, `region = "eu-west-1"`, `region = "cn-north-1"`,
			`arn:aws:iam::123456789012:role/lux-registry-pull`, `arn:aws-cn:iam::123456789012:role/lux-registry-pull`).Replace(good), "",
			`registry.integrations (LUX_REGISTRY_INTEGRATIONS): registry.host "123456789012.dkr.ecr.cn-north-1.amazonaws.com.cn" is in the aws-cn partition: integrations support the aws partition only`},
		"govcloud partition": {strings.NewReplacer(`eu-west-1.amazonaws.com"`, `us-gov-west-1.amazonaws.com"`, `region = "eu-west-1"`, `region = "us-gov-west-1"`,
			`arn:aws:iam::123456789012:role/lux-registry-pull`, `arn:aws-us-gov:iam::123456789012:role/lux-registry-pull`).Replace(good), "",
			`registry.integrations (LUX_REGISTRY_INTEGRATIONS): registry.host "123456789012.dkr.ecr.us-gov-west-1.amazonaws.com" is in the aws-us-gov partition: integrations support the aws partition only`},
		"unknown key": {sub(`repo_prefix = "dude"`, "repo_prefix = \"dude\"\nowner = \"x\""), "", "registry.integrations.dude.owner"},
		"name too long for ECR": {sub(`repo_prefix = "lux-gha/acme"`, `repo_prefix = "`+strings.Repeat("d", 248)+`"`), "",
			"longer than ECR's 256-character repository name"},
		"no registry":     {strings.TrimPrefix(goodIntegrations, "\n"), "", "registry.provider (LUX_REGISTRY_PROVIDER) is required"},
		"empty env":       {goodRegistry, "LUX_REGISTRY_INTEGRATIONS={}", "registry.integrations (LUX_REGISTRY_INTEGRATIONS): empty"},
		"env json":        {goodRegistry, "LUX_REGISTRY_INTEGRATIONS=[]", "LUX_REGISTRY_INTEGRATIONS"},
		"env null":        {goodRegistry, "LUX_REGISTRY_INTEGRATIONS=null", `LUX_REGISTRY_INTEGRATIONS: "null": expected a JSON object, not null`},
		"env two objects": {goodRegistry, "LUX_REGISTRY_INTEGRATIONS={} {}", `LUX_REGISTRY_INTEGRATIONS: "{} {}": expected one JSON object`},
		"env unknown":     {goodRegistry, `LUX_REGISTRY_INTEGRATIONS={"x":{"sa":"sa_x"}}`, "LUX_REGISTRY_INTEGRATIONS"},
	} {
		t.Run(name, func(t *testing.T) {
			registryEnvClear(t)
			if err := os.WriteFile(path, []byte(bad.file), 0o600); err != nil {
				t.Fatal(err)
			}
			if bad.env != "" {
				k, v, _ := strings.Cut(bad.env, "=")
				t.Setenv(k, v)
			}
			if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("error %v, want it to name %q", err, bad.want)
			}
		})
	}
}
