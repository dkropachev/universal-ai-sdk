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
 agents "github.com/dkropachev/universal-ai-sdk"
)
type backend struct{}
func(backend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.AgentID+":"+r.Prompt},ctx.Err()}
func(backend) CloseAgent(context.Context,string)error{return nil}
func main(){
 ctx:=context.Background()
 team,err:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex,OnApproval:func(context.Context,agents.ApprovalRequest)(agents.ApprovalDecision,error){return agents.Deny,nil}}}})
 if err!=nil{panic(err)};defer team.Close()
 a,err:=team.Start(ctx,"builder");if err!=nil{panic(err)};defer a.Close()
 h,err:=a.Message(ctx,"work");if err!=nil{panic(err)}
 if _,err:=h.Wait(ctx);err!=nil{panic(err)}
 if err:=a.Wait(ctx);err!=nil{panic(err)}
 if len(a.Results())!=1{panic("missing outcome")}
 if _,err:=team.Run(ctx,"builder","wrapper");err!=nil{panic(err)}
 if outcomes:=team.Parallel(ctx,agents.Task{Agent:"builder",Prompt:"follow-up"});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
}
GO
go mod tidy
go build ./...
go run .
