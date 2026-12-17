package server

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/spec"
)

var testPolicyTarget = RegistryPolicyTarget{Region: "eu-west-1", RepoPrefix: "lux-gha/acme",
	ContainerRoleARN: "arn:aws:iam::123456789012:role/lux-registry-container"}

// A branch-style grant: read the shared base images and the repository's
// tree, push its branch's cache only.
func TestRegistryPolicyGolden(t *testing.T) {
	got, err := CompileRegistryPolicy(testPolicyTarget, spec.RegistryAccess{
		Read: []string{"base/*", "widgets/*"},
		Push: []string{"widgets/cache/feature-x"},
	})
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["ecr:GetAuthorizationToken"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer","ecr:BatchCheckLayerAvailability"],` +
		`"Resource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/base/*","arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/widgets/*"]},` +
		`{"Effect":"Allow","Action":["ecr:InitiateLayerUpload","ecr:UploadLayerPart","ecr:CompleteLayerUpload","ecr:PutImage"],` +
		`"Resource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/widgets/cache/feature-x"]},` +
		`{"Effect":"Deny","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer","ecr:BatchCheckLayerAvailability"],` +
		`"NotResource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/base/*","arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/widgets/*"]},` +
		`{"Effect":"Deny","Action":["ecr:InitiateLayerUpload","ecr:UploadLayerPart","ecr:CompleteLayerUpload","ecr:PutImage"],` +
		`"NotResource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/widgets/cache/feature-x"]}]}`
	if string(got) != want {
		t.Fatalf("policy:\n%s\nwant:\n%s", got, want)
	}
	if !json.Valid(got) || strings.Contains(string(got), "${") {
		t.Fatal("not plain JSON")
	}
}

func TestRegistryPolicyReadOnly(t *testing.T) {
	got, err := CompileRegistryPolicy(testPolicyTarget, spec.RegistryAccess{Read: []string{"base/app"}, Push: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["ecr:GetAuthorizationToken"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer","ecr:BatchCheckLayerAvailability"],"Resource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/base/app"]},` +
		`{"Effect":"Deny","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer","ecr:BatchCheckLayerAvailability"],"NotResource":["arn:aws:ecr:eu-west-1:123456789012:repository/lux-gha/acme/base/app"]},` +
		`{"Effect":"Deny","Action":["ecr:InitiateLayerUpload","ecr:UploadLayerPart","ecr:CompleteLayerUpload","ecr:PutImage"],"Resource":"*"}]}`
	if string(got) != want {
		t.Fatalf("policy:\n%s\nwant:\n%s", got, want)
	}
}

func TestRegistryPolicyEmpty(t *testing.T) {
	for _, a := range []spec.RegistryAccess{{}, {Read: []string{}, Push: []string{}}} {
		got, err := CompileRegistryPolicy(testPolicyTarget, a)
		if got != nil || err != nil {
			t.Fatalf("%+v: %s %v", a, got, err)
		}
	}
}

func TestRegistryPolicyBadTarget(t *testing.T) {
	for _, tg := range []RegistryPolicyTarget{
		{Region: "eu-west-1", RepoPrefix: "p", ContainerRoleARN: "arn:aws-cn:iam::123456789012:role/r"},
		{Region: "eu-west-1", RepoPrefix: "p", ContainerRoleARN: "role/r"},
		{RepoPrefix: "p", ContainerRoleARN: testPolicyTarget.ContainerRoleARN},
	} {
		if _, err := CompileRegistryPolicy(tg, spec.RegistryAccess{Read: []string{"a"}}); err == nil {
			t.Errorf("%+v compiled", tg)
		}
	}
}

// The limit is on the compact bytes: exactly 2,048 compiles, 2,049 is
// refused with the typed error, never trimmed.
func TestRegistryPolicyLimit(t *testing.T) {
	// Every ARN appears twice (Allow and Deny), so lengths step by two;
	// an empty push list (Deny on "*") shifts the parity.
	var at, over spec.RegistryAccess
	for _, push := range [][]string{{}, {"a/b"}} {
		for n := 1; n < 400; n++ {
			a := spec.RegistryAccess{Read: []string{"a/*", "c/" + strings.Repeat("y", 200), "b/" + strings.Repeat("x", n)}, Push: push}
			if len(push) == 0 {
				a.Read = append(a.Read, "d/"+strings.Repeat("z", 200))
			}
			b, err := marshalRegistryPolicy(testPolicyTarget, a)
			if err != nil {
				t.Fatal(err)
			}
			switch len(b) {
			case MaxRegistryPolicyBytes:
				at = a
			case MaxRegistryPolicyBytes + 1:
				over = a
			}
		}
	}
	if at.Read == nil || over.Read == nil {
		t.Fatal("found no access compiling to exactly 2048 and 2049 bytes")
	}
	b, err := CompileRegistryPolicy(testPolicyTarget, at)
	if err != nil || len(b) != MaxRegistryPolicyBytes {
		t.Fatalf("at the limit: %d %v", len(b), err)
	}
	b, err = CompileRegistryPolicy(testPolicyTarget, over)
	var tooLarge *RegistryPolicyTooLargeError
	if b != nil || !errors.As(err, &tooLarge) || tooLarge.Size != MaxRegistryPolicyBytes+1 {
		t.Fatalf("one over: %d %v", len(b), err)
	}
}
