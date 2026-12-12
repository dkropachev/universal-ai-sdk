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
 "time"
 agents "github.com/dkropachev/universal-ai-sdk"
)
type backend struct{}
func(backend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.AgentID+":"+r.Prompt},ctx.Err()}
func(backend) CloseAgent(context.Context,string)error{return nil}
type contentBackend struct{backend}
func(contentBackend) ValidateContent(agents.Request)error{return nil}
func(contentBackend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.Content[0].Text},ctx.Err()}
// Cancel before cleanup waits; a broken finalizer must fail this check locally.
func closeWithin(cancel context.CancelFunc, finish func()error){
 cancel()
 done:=make(chan error,1)
 go func(){done<-finish()}()
 select{
 case err:=<-done:if err!=nil{panic(err)}
 case <-time.After(5*time.Second):panic("downstream cleanup deadline exceeded")
 }
}
func main(){
 // This watchdog also bounds wrapper calls that may wait internally without ctx.
 watchdog:=time.AfterFunc(30*time.Second,func(){panic("downstream runtime deadline exceeded")})
 defer watchdog.Stop()
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second)
 defer cancel()
 reviewed,err:=agents.ReviewedCapabilities(agents.Codex);if err!=nil{panic(err)}
 if reviewed.Lookup(agents.FeatureImages).Support!=agents.SupportSupported||reviewed.Lookup(agents.FeatureFork).Support!=agents.SupportUnsupported{panic("invalid reviewed support")}
 var typed *agents.Error
 rejected:=error(&agents.Error{Kind:agents.ErrOwnershipConflict})
 if !errors.Is(rejected,agents.ErrOwnershipConflict)||!errors.As(rejected,&typed){panic("typed errors unavailable")}
 team,err:=agents.New(agents.Options{Backend:backend{},QueueCapacity:2,ProviderConcurrency:map[agents.Provider]int{agents.Codex:1},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex,OnApproval:func(context.Context,agents.ApprovalRequest)(agents.ApprovalDecision,error){return agents.Deny,nil}}}})
 if err!=nil{panic(err)};defer closeWithin(cancel,team.Close)
 a,err:=team.Start(ctx,"builder");if err!=nil{panic(err)};defer closeWithin(cancel,a.Close)
 capabilities,err:=a.Capabilities();if err!=nil||capabilities.State!="unknown"||capabilities.Lookup(agents.FeatureImages).Support!=agents.SupportUnknown{panic("legacy backend capabilities")}
 h,err:=a.Message(ctx,"work");if err!=nil{panic(err)}
 if _,err:=h.Wait(ctx);err!=nil{panic(err)}
 if err:=a.Wait(ctx);err!=nil{panic(err)}
 if len(a.Results())!=1{panic("missing outcome")}
 if s:=a.Status();s.AgentID==""||s.Agent!="builder"||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid instance snapshot")}
 before:=a.Status()
 if before!=a.Status(){panic("instance status equality changed")}
 keyed:=map[agents.AgentStatus]string{before:"owned"}
 if keyed[a.Status()]!="owned"{panic("instance status map key changed")}
 positional:=agents.AgentStatus{agents.QueueStatus{},before.AgentID,before.Agent,before.Provider,before.Closed}
 if positional!=before{panic("instance status shape changed")}
 detail:=a.DetailedStatus()
 if detail.AgentStatus!=before||len(detail.Tasks)!=0{panic("invalid detailed instance snapshot")}
 if detail:=team.DetailedStatus();len(detail.Agents)!=1||detail.Agents[0].AgentStatus!=before||detail.QueueStatus!=(agents.QueueStatus{}){panic("invalid detailed workload snapshot")}
 if s:=team.Status();len(s.Agents)!=1||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid workload snapshot")}
 if _,err:=team.Run(ctx,"builder","wrapper");err!=nil{panic(err)}
 if outcomes:=team.Parallel(ctx,agents.Task{Agent:"builder",Prompt:"follow-up"});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 rich,err:=agents.New(agents.Options{Backend:contentBackend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}}});if err!=nil{panic(err)};defer closeWithin(cancel,rich.Close)
 blocks:=[]agents.ContentBlock{{Type:agents.ContentText,Text:"image review"}}
 if _,err:=rich.RunContent(ctx,"builder",blocks...);err!=nil{panic(err)}
 if outcomes:=rich.ParallelContent(ctx,agents.ContentTask{Agent:"builder",Content:blocks});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 owned,err:=rich.Start(ctx,"builder");if err!=nil{panic(err)};defer closeWithin(cancel,owned.Close)
 contentHandle,err:=owned.MessageContent(ctx,blocks...);if err!=nil{panic(err)};if _,err:=contentHandle.Wait(ctx);err!=nil{panic(err)}
 correlation:=agents.Correlation{CollaborationID:"room",WorkID:"work",Participant:"builder"}
 correlated,err:=a.MessageWithOptions(ctx,"correlated",agents.MessageOptions{Correlation:correlation});if err!=nil{panic(err)}
 result,err:=correlated.Wait(ctx);if err!=nil{panic(err)}
 if result.AgentID!=a.Status().AgentID||result.Correlation!=correlation||result.Cost.Correlation!=correlation{panic("invalid correlation")}
 if summary:=team.Ledger().SummaryFor(agents.SpendingFilter{AgentID:result.AgentID,Correlation:correlation});summary.Tasks!=1{panic("invalid correlation filter")}
 contentCorrelated,err:=owned.MessageContentWithOptions(ctx,agents.MessageOptions{Correlation:correlation},blocks...);if err!=nil{panic(err)};if _,err:=contentCorrelated.Wait(ctx);err!=nil{panic(err)}
 limited,err:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}},SpendingLimits:&agents.SpendingLimits{Run:&agents.SpendingLimit{LimitUSD:1,ReservationUSD:0.1,Valuation:agents.ReportedValuation,UnknownCost:agents.DenyUnknownCost}}});if err!=nil{panic(err)};defer closeWithin(cancel,limited.Close)
 eligibility,err:=limited.SpendingEligibility("builder");if err!=nil||!eligibility.Eligible||eligibility.Run.ReservedUSD!=0{panic("invalid spending snapshot")}
 if _,err:=limited.Run(ctx,"builder","unknown cost");err!=nil{panic(err)}
 eligibility,err=limited.SpendingEligibility("builder");if err!=nil||eligibility.Eligible||eligibility.Run.SpentUSD!=nil||eligibility.Run.UnknownTasks!=1{panic("unknown spending coerced")}
 if _,err:=limited.Run(ctx,"builder","denied");!errors.Is(err,agents.ErrBudgetUnknownCost)||!errors.As(err,&typed){panic("untyped spending denial")}
 _=agents.Task{"builder","positional compatibility"}
}
GO
go mod tidy
go build ./...
go run .
