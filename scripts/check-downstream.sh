#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' EXIT HUP INT TERM
cd "$consumer"
go mod init downstream-check >/dev/null
go mod edit -require=github.com/dkropachev/universal-ai-sdk@v0.0.0
go mod edit "-replace=github.com/dkropachev/universal-ai-sdk=$repo"
cat > main.go <<'GO'
package main
import (
 "context"
 "errors"
 agents "github.com/dkropachev/universal-ai-sdk"
)
type backend struct{}
func(backend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.AgentID+":"+r.Prompt},ctx.Err()}
func(backend) CloseAgent(context.Context,string)error{return nil}
type contentBackend struct{backend}
func(contentBackend) ValidateContent(agents.Request)error{return nil}
func(contentBackend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.Content[0].Text},ctx.Err()}
func main(){
 ctx:=context.Background()
 reviewed,err:=agents.ReviewedCapabilities(agents.Codex);if err!=nil{panic(err)}
 if reviewed.Lookup(agents.FeatureImages).Support!=agents.SupportSupported||reviewed.Lookup(agents.FeatureFork).Support!=agents.SupportUnsupported{panic("invalid reviewed support")}
 var typed *agents.Error
 rejected:=error(&agents.Error{Kind:agents.ErrOwnershipConflict})
 if !errors.Is(rejected,agents.ErrOwnershipConflict)||!errors.As(rejected,&typed){panic("typed errors unavailable")}
 team,err:=agents.New(agents.Options{Backend:backend{},QueueCapacity:2,ProviderConcurrency:map[agents.Provider]int{agents.Codex:1},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex,OnApproval:func(context.Context,agents.ApprovalRequest)(agents.ApprovalDecision,error){return agents.Deny,nil}}}})
 if err!=nil{panic(err)};defer team.Close()
 a,err:=team.Start(ctx,"builder");if err!=nil{panic(err)};defer a.Close()
 capabilities,err:=a.Capabilities();if err!=nil||capabilities.State!="unknown"||capabilities.Lookup(agents.FeatureImages).Support!=agents.SupportUnknown{panic("legacy backend capabilities")}
 h,err:=a.Message(ctx,"work");if err!=nil{panic(err)}
 if _,err:=h.Wait(ctx);err!=nil{panic(err)}
 if err:=a.Wait(ctx);err!=nil{panic(err)}
 if len(a.Results())!=1{panic("missing outcome")}
 if s:=a.Status();s.AgentID==""||s.Agent!="builder"||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid instance snapshot")}
 if s:=team.Status();len(s.Agents)!=1||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid workload snapshot")}
 if _,err:=team.Run(ctx,"builder","wrapper");err!=nil{panic(err)}
 if outcomes:=team.Parallel(ctx,agents.Task{Agent:"builder",Prompt:"follow-up"});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 rich,err:=agents.New(agents.Options{Backend:contentBackend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}}});if err!=nil{panic(err)};defer rich.Close()
 blocks:=[]agents.ContentBlock{{Type:agents.ContentText,Text:"image review"}}
 if _,err:=rich.RunContent(ctx,"builder",blocks...);err!=nil{panic(err)}
 if outcomes:=rich.ParallelContent(ctx,agents.ContentTask{Agent:"builder",Content:blocks});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 owned,err:=rich.Start(ctx,"builder");if err!=nil{panic(err)};defer owned.Close()
 contentHandle,err:=owned.MessageContent(ctx,blocks...);if err!=nil{panic(err)};if _,err:=contentHandle.Wait(ctx);err!=nil{panic(err)}
}
GO
go mod tidy
go build ./...
go run .
