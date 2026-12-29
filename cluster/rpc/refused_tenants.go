//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package rpc

import (
	"errors"
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	entSchema "github.com/weaviate/weaviate/entities/schema"
)

// refusedTenantsReason marks a status whose BadRequest field violations are the refused tenants.
const refusedTenantsReason = "TENANTS_REFUSED"

// refusedTenantsStatus carries the refused names as field violations, so the forwarding
// node can retry the rest of the request. The message only summarizes the reasons, so
// each crosses once, because gRPC caps the size of the whole status.
func refusedTenantsStatus(refused *entSchema.RefusedTenantsError, err error) error {
	summary := fmt.Sprintf("%v: %s", clusterSchema.ErrBadRequest, refused.Refused[0].Reason)
	if more := len(refused.Refused) - 1; more > 0 {
		summary = fmt.Sprintf("%s, and %d more", summary, more)
	}
	br := &errdetails.BadRequest{FieldViolations: make([]*errdetails.BadRequest_FieldViolation, len(refused.Refused))}
	for i, r := range refused.Refused {
		br.FieldViolations[i] = &errdetails.BadRequest_FieldViolation{Field: r.Name, Description: r.Reason}
	}
	st, derr := status.New(codes.InvalidArgument, summary).WithDetails(&errdetails.ErrorInfo{Reason: refusedTenantsReason}, br)
	if derr != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return st.Err()
}

// refusedTenants rebuilds the refusal refusedTenantsStatus put on st, carrying the leader's
// full message as a status error, or returns nil.
func refusedTenants(st *status.Status) *entSchema.RefusedTenantsError {
	var tagged bool
	var br *errdetails.BadRequest
	for _, d := range st.Details() {
		switch d := d.(type) {
		case *errdetails.ErrorInfo:
			tagged = tagged || d.GetReason() == refusedTenantsReason
		case *errdetails.BadRequest:
			br = d
		}
	}
	if !tagged || len(br.GetFieldViolations()) == 0 {
		return nil
	}

	names := make([]string, len(br.GetFieldViolations()))
	conflicts := make(map[string]error, len(names))
	for i, v := range br.GetFieldViolations() {
		names[i] = v.GetField()
		conflicts[v.GetField()] = errors.New(v.GetDescription())
	}
	refused := clusterSchema.RefuseTenants(names, conflicts)
	refused.Err = status.Error(codes.InvalidArgument, refused.Error())
	return refused
}
