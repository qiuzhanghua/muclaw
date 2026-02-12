package channels

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type FeishuConfig struct {
	AppID             string
	AppSecret         string
	VerificationToken string
	EncryptKey        string
	Port              int
	Endpoint          string
	ChatID            string
	ReceiveIDType     string
}

type FeishuChannel struct {
	config   FeishuConfig
	handler  func(Message)
	stopped  chan bool
	server   *http.Server
	client   *http.Client
	tokenMu  sync.RWMutex
	token    string
	tokenExp time.Time
}

func NewFeishuChannel(config FeishuConfig) *FeishuChannel {
	return &FeishuChannel{
		config:  config,
		stopped: make(chan bool),
		client:  &http.Client{Timeout: 10 * time.Second},
	}
}

func (f *FeishuChannel) Name() string {
	return "feishu"
}

func (f *FeishuChannel) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc(f.config.Endpoint, f.handleWebhook)
	f.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", f.config.Port),
		Handler: mux,
	}
	go f.server.ListenAndServe()
	go f.tokenRefreshLoop()
	return nil
}

func (f *FeishuChannel) Stop() error {
	close(f.stopped)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return f.server.Shutdown(ctx)
}

func (f *FeishuChannel) Send(msg Message) error {
	accessToken, err := f.getAccessToken()
	if err != nil {
		return err
	}
	receiveIDType := f.config.ReceiveIDType
	if receiveIDType == "" {
		receiveIDType = "open_id"
	}
	url := fmt.Sprintf("https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=%s", receiveIDType)
	reqBody := map[string]any{
		"receive_id": f.config.ChatID,
		"msg_type":   "text",
		"content":    fmt.Sprintf(`{"text":"%s"}`, msg.Text),
	}
	jsonData, _ := json.Marshal(reqBody)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(jsonData))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("feishu send failed: %s", body)
	}
	return nil
}

func (f *FeishuChannel) SetMessageHandler(handler func(Message)) {
	f.handler = handler
}

func (f *FeishuChannel) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var generic map[string]any
	if err := json.Unmarshal(body, &generic); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if typ, ok := generic["type"].(string); ok && typ == "url_verification" {
		challenge, _ := generic["challenge"].(string)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"challenge": challenge,
		})
		return
	}
	var event FeishuEvent
	if err := json.Unmarshal(body, &event); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if event.Header.EventType != "im.message.receive_v1" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if f.handler != nil {
		var contentMap map[string]string
		if err := json.Unmarshal([]byte(event.Event.Message.Content), &contentMap); err != nil {
			w.WriteHeader(http.StatusOK)
			return
		}
		text := contentMap["text"]
		timestamp, _ := strconv.ParseInt(event.Event.Message.CreateTime, 10, 64)
		msg := Message{
			ID:        event.Event.Message.MessageID,
			Channel:   "feishu",
			Sender:    event.Event.Sender.SenderID.OpenID,
			Text:      text,
			Timestamp: timestamp,
		}
		f.handler(msg)
	}
	w.WriteHeader(http.StatusOK)
}

func (f *FeishuChannel) getAccessToken() (string, error) {
	f.tokenMu.RLock()
	if f.token != "" && time.Now().Before(f.tokenExp) {
		defer f.tokenMu.RUnlock()
		return f.token, nil
	}
	f.tokenMu.RUnlock()
	f.tokenMu.Lock()
	defer f.tokenMu.Unlock()
	url := "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
	reqBody := map[string]string{
		"app_id":     f.config.AppID,
		"app_secret": f.config.AppSecret,
	}
	jsonData, _ := json.Marshal(reqBody)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(jsonData))
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
		Expire            int    `json:"expire"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	if result.Code != 0 {
		return "", fmt.Errorf("feishu auth error: %s", result.Msg)
	}
	f.token = result.TenantAccessToken
	f.tokenExp = time.Now().Add(time.Duration(result.Expire) * time.Second)
	return f.token, nil
}

func (f *FeishuChannel) tokenRefreshLoop() {
	ticker := time.NewTicker(30 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			f.getAccessToken()
		case <-f.stopped:
			return
		}
	}
}

type FeishuEvent struct {
	Schema string `json:"schema"`
	Header struct {
		EventID    string `json:"event_id"`
		Token      string `json:"token"`
		CreateTime string `json:"create_time"`
		EventType  string `json:"event_type"`
		TenantKey  string `json:"tenant_key"`
		AppID      string `json:"app_id"`
	} `json:"header"`
	Event struct {
		Sender struct {
			SenderID struct {
				OpenID  string `json:"open_id"`
				UnionID string `json:"union_id"`
				UserID  string `json:"user_id"`
			} `json:"sender_id"`
			SenderType string `json:"sender_type"`
			TenantKey  string `json:"tenant_key"`
		} `json:"sender"`
		Message struct {
			MessageID   string `json:"message_id"`
			RootID      string `json:"root_id"`
			ParentID    string `json:"parent_id"`
			CreateTime  string `json:"create_time"`
			ChatID      string `json:"chat_id"`
			ChatType    string `json:"chat_type"`
			MessageType string `json:"message_type"`
			Content     string `json:"content"`
		} `json:"message"`
	} `json:"event"`
}
