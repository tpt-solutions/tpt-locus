package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

func httpBase(raw string) string {
	u := strings.TrimPrefix(raw, "ws://")
	u = strings.TrimPrefix(u, "wss://")
	return "http://" + u
}

func wsBase(raw string) string {
	u := strings.TrimPrefix(raw, "http://")
	u = strings.TrimPrefix(u, "https://")
	return "ws://" + u
}

func makeHdr(token string) http.Header {
	h := http.Header{}
	if token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	return h
}

func submitGoal(url, token, goal string) (string, error) {
	body, _ := json.Marshal(map[string]string{"goal": goal, "capability": "load"})
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		return "", fmt.Errorf("submit status %d: %s", resp.StatusCode, string(data))
	}
	var out struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return "", err
	}
	return out.TaskID, nil
}

func unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}
