package auth

import (
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	keelpb "github.com/go-keel/keel/proto/keel/v1"
)

var getGlobalOperationWhiteList = sync.OnceValue(func() *operationWhiteList { return newOperationWhiteList() })

type operationWhiteList struct {
	operations map[string]struct{}
}

func (l *operationWhiteList) Contains(operation string) bool {
	if operation == "" {
		return false
	}
	_, exists := l.operations[operation]
	return exists
}

// livenessOperations are the gRPC health service's methods, anonymous like the HTTP /health: they say only whether the
// process serves, and their descriptors live in grpc-go, so the anonymous annotation cannot be put on them. Without
// this, a client's health check (on by default in Kratos, and it carries no token) is rejected by a server with auth,
// which then counts as unhealthy, and every call to it fails.
var livenessOperations = []string{
	grpc_health_v1.Health_Check_FullMethodName,
	grpc_health_v1.Health_Watch_FullMethodName,
	grpc_health_v1.Health_List_FullMethodName,
}

func newOperationWhiteList() *operationWhiteList {
	allowAnonymousOperations := make(map[string]struct{})
	for _, op := range livenessOperations {
		allowAnonymousOperations[op] = struct{}{}
	}

	files := protoregistry.GlobalFiles

	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		if fd.Services().Len() == 0 {
			return true
		}

		for i := 0; i < fd.Services().Len(); i++ {
			service := fd.Services().Get(i)

			for j := 0; j < service.Methods().Len(); j++ {
				method := service.Methods().Get(j)

				opts := method.Options().(*descriptorpb.MethodOptions)
				authRule := proto.GetExtension(opts, keelpb.E_Auth).(*keelpb.AuthRule)
				if authRule != nil && authRule.AllowAnonymous {
					allowAnonymousOperations[parseFullMethodToOperation(method.FullName())] = struct{}{}
				}

			}
		}

		return true
	})

	return &operationWhiteList{
		operations: allowAnonymousOperations,
	}
}

// parseFullMethodToOperation turns "api.template.v1.Example.CreateExample" into the kratos operation
// "/api.template.v1.Example/CreateExample"; a name without a dot yields "".
func parseFullMethodToOperation(fullName protoreflect.FullName) string {
	name := string(fullName)
	index := strings.LastIndex(name, ".")
	if index < 0 {
		return ""
	}
	return fmt.Sprintf("/%s/%s", name[:index], name[index+1:])
}
