package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"

	"github.com/marcioapm/lux/internal/spec"
)

// MaxRegistryPolicyBytes is the largest session policy luxd compiles: STS
// refuses larger inline session policies.
const MaxRegistryPolicyBytes = 2048

// RegistryPolicyTooLargeError: the policy for an access is over the
// limit. Nothing is dropped or broadened to make it fit.
type RegistryPolicyTooLargeError struct{ Size, Limit int }

func (e *RegistryPolicyTooLargeError) Error() string {
	return fmt.Sprintf("registry access compiles to a %d-byte session policy, over the %d-byte limit: ask for fewer or broader paths", e.Size, e.Limit)
}

// The ECR actions a grant allows, by group.
var (
	ecrReadActions = []string{"ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer", "ecr:BatchCheckLayerAvailability"}
	ecrPushActions = []string{"ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage"}
)

// containerRoleRe: a role in the aws partition; the account is the capture.
var containerRoleRe = regexp.MustCompile(`^arn:aws:iam::([0-9]{12}):role/[A-Za-z0-9+=,.@_/-]{1,512}$`)

// RegistryPolicyTarget is where a compiled policy's ARNs point.
type RegistryPolicyTarget struct {
	Region, RepoPrefix, ContainerRoleARN string
}

// policyStatement keeps field order stable; omitempty leaves out the
// resource field a statement does not use.
type policyStatement struct {
	Effect      string   `json:"Effect"`
	Action      []string `json:"Action"`
	Resource    any      `json:"Resource,omitempty"`
	NotResource []string `json:"NotResource,omitempty"`
}

type policyDocument struct {
	Version   string            `json:"Version"`
	Statement []policyStatement `json:"Statement"`
}

// CompileRegistryPolicy is the IAM session policy for a canonical access:
// compact JSON allowing exactly its read and push repositories (and
// GetAuthorizationToken), with each group explicitly denied everywhere
// else. Empty access is nil: no policy, and no role to assume. Over
// MaxRegistryPolicyBytes is a *RegistryPolicyTooLargeError.
func CompileRegistryPolicy(t RegistryPolicyTarget, a spec.RegistryAccess) ([]byte, error) {
	if a.Empty() {
		return nil, nil
	}
	b, err := marshalRegistryPolicy(t, a)
	if err != nil {
		return nil, err
	}
	if err := checkRegistryPolicySize(b); err != nil {
		return nil, err
	}
	return b, nil
}

// checkRegistryPolicySize refuses a policy over MaxRegistryPolicyBytes.
func checkRegistryPolicySize(b []byte) error {
	if len(b) > MaxRegistryPolicyBytes {
		return &RegistryPolicyTooLargeError{Size: len(b), Limit: MaxRegistryPolicyBytes}
	}
	return nil
}

func marshalRegistryPolicy(t RegistryPolicyTarget, a spec.RegistryAccess) ([]byte, error) {
	m := containerRoleRe.FindStringSubmatch(t.ContainerRoleARN)
	if m == nil {
		return nil, fmt.Errorf("container_role_arn %q: want arn:aws:iam::<account>:role/<name>", t.ContainerRoleARN)
	}
	if t.Region == "" || t.RepoPrefix == "" {
		return nil, fmt.Errorf("registry policy: region and repository prefix are required")
	}
	arns := func(paths []string) []string {
		out := make([]string, len(paths))
		for i, p := range paths {
			out[i] = fmt.Sprintf("arn:aws:ecr:%s:%s:repository/%s/%s", t.Region, m[1], t.RepoPrefix, p)
		}
		return out
	}
	read, push := arns(a.Read), arns(a.Push)
	doc := policyDocument{Version: "2012-10-17", Statement: []policyStatement{
		{Effect: "Allow", Action: []string{"ecr:GetAuthorizationToken"}, Resource: "*"},
	}}
	if len(read) > 0 {
		doc.Statement = append(doc.Statement, policyStatement{Effect: "Allow", Action: ecrReadActions, Resource: read})
	}
	if len(push) > 0 {
		doc.Statement = append(doc.Statement, policyStatement{Effect: "Allow", Action: ecrPushActions, Resource: push})
	}
	doc.Statement = append(doc.Statement, denyOutside(ecrReadActions, read), denyOutside(ecrPushActions, push))
	return json.Marshal(doc)
}

// denyOutside denies actions on everything but arns; with none, everywhere.
func denyOutside(actions, arns []string) policyStatement {
	if len(arns) == 0 {
		return policyStatement{Effect: "Deny", Action: actions, Resource: "*"}
	}
	return policyStatement{Effect: "Deny", Action: actions, NotResource: arns}
}

// errRegistryPolicyTooLarge is the API's answer to one.
func errRegistryPolicyTooLarge(e *RegistryPolicyTooLargeError) error {
	return errf(http.StatusUnprocessableEntity, "registry_policy_too_large", "%s", e.Error())
}
