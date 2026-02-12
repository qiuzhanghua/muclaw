package channels

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type DingtalkConfig struct {
	AppKey     string
	AppSecret  string
	Token      string
	AESKey     string
	Port       int
	Endpoint   string
	RobotCode  string
	ReceiverID string
}

type DingtalkChannel struct {
	config   DingtalkConfig
	handler  func(Message)
	stopped  chan bool
	server   *http.Server
	client   *http.Client
	tokenMu  sync.RWMutex
	token    string
	tokenExp time.Time
}

func NewDingtalkChannel(config DingtalkConfig) *DingtalkChannel {
	return &DingtalkChannel{
		config:  config,
		stopped: make(chan bool),
		client:  &http.Client{Timeout: 10 * time.Second},
	}
}

func (d *DingtalkChannel) Name() string {
	return "dingtalk"
}

func (d *DingtalkChannel) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc(d.config.Endpoint, d.handleCallback)
	d.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", d.config.Port),
		Handler: mux,
	}
	go d.server.ListenAndServe()
	go d.tokenRefreshLoop()
	return nil
}

func (d *DingtalkChannel) Stop() error {
	close(d.stopped)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return d.server.Shutdown(ctx)
}

func (d *DingtalkChannel) Send(msg Message) error {
	accessToken, err := d.getAccessToken()
	if err != nil {
		return err
	}
	url := "https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend"
	if d.config.ReceiverID == "" {
		return fmt.Errorf("dingtalk receiver ID not configured")
	}
	reqBody := map[string]any{
		"robotCode": d.config.RobotCode,
		"userIds":   []string{d.config.ReceiverID},
		"msgKey":    "sampleText",
		"msgParam":  fmt.Sprintf(`{"content":"%s"}`, msg.Text),
	}
	jsonData, _ := json.Marshal(reqBody)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(jsonData))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", accessToken)
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("dingtalk send failed: %s", body)
	}
	return nil
}

func (d *DingtalkChannel) SetMessageHandler(handler func(Message)) {
	d.handler = handler
}

func (d *DingtalkChannel) handleCallback(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" {
		d.handleURLVerification(w, r)
		return
	}
	if r.Method != "POST" {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var encryptedReq map[string]string
	if err := json.Unmarshal(body, &encryptedReq); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	encrypt, ok := encryptedReq["encrypt"]
	if !ok {
		http.Error(w, "missing encrypt field", http.StatusBadRequest)
		return
	}
	timestamp := r.URL.Query().Get("timestamp")
	nonce := r.URL.Query().Get("nonce")
	signature := r.URL.Query().Get("signature")
	if !d.verifySignature(timestamp, nonce, encrypt, signature) {
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	decrypted, err := d.decrypt(encrypt)
	if err != nil {
		http.Error(w, "decryption failed", http.StatusBadRequest)
		return
	}
	var event DingtalkEvent
	if err := json.Unmarshal([]byte(decrypted), &event); err != nil {
		http.Error(w, "invalid event json", http.StatusBadRequest)
		return
	}
	if event.EventType == "check_url" {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"msg_signature": d.generateResponseSignature(timestamp, nonce, encrypt),
			"encrypt":       encrypt,
			"timeStamp":     timestamp,
			"nonce":         nonce,
		})
		return
	}
	if d.handler != nil && event.EventType == "im.message.receive" {
		msg := Message{
			ID:        event.MsgID,
			Channel:   "dingtalk",
			Sender:    event.SenderID,
			Text:      event.Text.Content,
			Timestamp: event.CreateAt,
		}
		d.handler(msg)
	}
	w.Header().Set("Content-Type", "application/json")
	response := map[string]any{
		"code": 200,
	}
	json.NewEncoder(w).Encode(response)
}

func (d *DingtalkChannel) handleURLVerification(w http.ResponseWriter, r *http.Request) {
	timestamp := r.URL.Query().Get("timestamp")
	nonce := r.URL.Query().Get("nonce")
	signature := r.URL.Query().Get("signature")
	echostr := r.URL.Query().Get("echostr")
	computedSignature := d.calculateSignature(timestamp, nonce, d.config.Token, "")
	if computedSignature != signature {
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	w.Write([]byte(echostr))
}

func (d *DingtalkChannel) verifySignature(timestamp, nonce, encrypt, signature string) bool {
	computed := d.calculateSignature(timestamp, nonce, d.config.Token, encrypt)
	return computed == signature
}

func (d *DingtalkChannel) calculateSignature(timestamp, nonce, token, encrypt string) string {
	arr := []string{token, timestamp, nonce}
	if encrypt != "" {
		arr = append(arr, encrypt)
	}
	sort.Strings(arr)
	joined := strings.Join(arr, "")
	h := sha1.New()
	h.Write([]byte(joined))
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (d *DingtalkChannel) generateResponseSignature(timestamp, nonce, encrypt string) string {
	return d.calculateSignature(timestamp, nonce, d.config.Token, encrypt)
}

func (d *DingtalkChannel) decrypt(encrypt string) (string, error) {
	if d.config.AESKey == "" {
		return encrypt, nil
	}
	key, err := base64.StdEncoding.DecodeString(d.config.AESKey + "=")
	if err != nil {
		return "", err
	}
	ciphertext, err := base64.StdEncoding.DecodeString(encrypt)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	iv := make([]byte, aes.BlockSize)
	mode := cipher.NewCBCDecrypter(block, iv)
	plaintext := make([]byte, len(ciphertext))
	mode.CryptBlocks(plaintext, ciphertext)
	plaintext = pkcs7Unpad(plaintext)
	return string(plaintext), nil
}

func pkcs7Unpad(data []byte) []byte {
	length := len(data)
	unpadding := int(data[length-1])
	return data[:(length - unpadding)]
}

func (d *DingtalkChannel) getAccessToken() (string, error) {
	d.tokenMu.RLock()
	if d.token != "" && time.Now().Before(d.tokenExp) {
		defer d.tokenMu.RUnlock()
		return d.token, nil
	}
	d.tokenMu.RUnlock()
	d.tokenMu.Lock()
	defer d.tokenMu.Unlock()
	url := "https://api.dingtalk.com/v1.0/oauth2/accessToken"
	reqBody := map[string]string{
		"appKey":    d.config.AppKey,
		"appSecret": d.config.AppSecret,
	}
	jsonData, _ := json.Marshal(reqBody)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(jsonData))
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result struct {
		Code        int    `json:"code"`
		Message     string `json:"message"`
		AccessToken string `json:"accessToken"`
		ExpireIn    int    `json:"expireIn"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	if result.Code != 0 {
		return "", fmt.Errorf("dingtalk auth error: %s", result.Message)
	}
	d.token = result.AccessToken
	d.tokenExp = time.Now().Add(time.Duration(result.ExpireIn) * time.Second)
	return d.token, nil
}

func (d *DingtalkChannel) tokenRefreshLoop() {
	ticker := time.NewTicker(30 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			d.getAccessToken()
		case <-d.stopped:
			return
		}
	}
}

type DingtalkEvent struct {
	EventType        string `json:"EventType"`
	SessionWebhook   string `json:"sessionWebhook"`
	ChatbotUserID    string `json:"chatbotUserId"`
	ConversationID   string `json:"conversationId"`
	SenderID         string `json:"senderId"`
	SenderNick       string `json:"senderNick"`
	IsAdmin          bool   `json:"isAdmin"`
	SenderStaffID    string `json:"senderStaffId"`
	ChatbotCorpID    string `json:"chatbotCorpId"`
	SenderCorpID     string `json:"senderCorpId"`
	ConversationType string `json:"conversationType"`
	MsgID            string `json:"msgId"`
	CreateAt         int64  `json:"createAt"`
	Text             struct {
		Content string `json:"content"`
	} `json:"text"`
	Msgtype string `json:"msgtype"`
}
