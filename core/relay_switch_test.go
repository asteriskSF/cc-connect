package core

import (
	"strings"
	"testing"
	"time"
)

// AC14: with the built-in relay switched off, the agent system prompt has no
// relay section (in every language) and agent sessions are told so.
func TestRelayPromptSwitch(t *testing.T) {
	t.Cleanup(func() { SetRelayDisabled(false) })
	for _, lang := range []Language{LangEnglish, LangChinese, LangTraditionalChinese, LangJapanese, LangSpanish} {
		relaySection := i18nT(lang, MsgAgentRelayToolPrompt)
		SetRelayDisabled(false)
		if on := AgentSystemPromptForLang(lang); !strings.Contains(on, relaySection) {
			t.Fatalf("%v: relay section missing with the relay on", lang)
		}
		SetRelayDisabled(true)
		off := AgentSystemPromptForLang(lang)
		if strings.Contains(off, relaySection) || strings.Contains(off, "cc-connect relay") {
			t.Errorf("%v: relay section still in the prompt with the relay switched off", lang)
		}
		for _, key := range []MsgKey{MsgAgentSendToolPrompt, MsgAgentCronToolPrompt, MsgAgentTimerToolPrompt} {
			if !strings.Contains(off, i18nT(lang, key)) {
				t.Errorf("%v: %s missing with the relay switched off", lang, key)
			}
		}
		if !strings.HasSuffix(off, agentSystemPromptFooter) {
			t.Errorf("%v: footer missing with the relay switched off", lang)
		}
	}
}

// Agent sessions get CC_RELAY_DISABLED=1 only while the relay is switched off.
func TestRelaySwitchSessionEnv(t *testing.T) {
	t.Cleanup(func() { SetRelayDisabled(false) })
	for _, disabled := range []bool{false, true} {
		SetRelayDisabled(disabled)
		agent := &sessionEnvRecordingAgent{session: newResultAgentSession("ok")}
		p := &stubPlatformEngine{n: "test"}
		e := NewEngine("test", agent, []Platform{p}, "", LangEnglish)
		e.ReceiveMessage(p, &Message{SessionKey: "test:u", Platform: "test", UserID: "u", Content: "hi", ReplyCtx: "ctx"})
		deadline := time.Now().Add(3 * time.Second)
		for agent.EnvValue("CC_PROJECT") == "" && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if agent.EnvValue("CC_PROJECT") == "" {
			t.Fatal("session env never set")
		}
		if has := agent.EnvValue(RelayDisabledEnv) == "1"; has != disabled {
			t.Errorf("relay disabled=%v: session env has %s=1: %v", disabled, RelayDisabledEnv, has)
		}
		_ = e.Stop()
	}
}
