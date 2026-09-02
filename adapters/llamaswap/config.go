package llamaswap

import (
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// Model is everything this adapter needs out of llama-swap's config.yaml: the
// name it is addressed by, the context it was started with, the weights file
// that decides its reservation, and what evicting it costs.
type Model struct {
	Name string
	// Path is the GGUF the model command loads, with llama-swap's ${macros}
	// expanded. Empty when the command names none, which is a model this
	// adapter cannot size and therefore does not advertise.
	Path string
	Ctx  int
	// SwapCost is the model's entry in `matrix.evict_costs`, in seconds — the
	// number §8.2 puts in the advert as swap_cost_s so the score can see what a
	// cold placement costs. Zero when the config does not say.
	SwapCost int
}

// LoadConfig reads llama-swap's config.yaml.
func LoadConfig(path string) ([]Model, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseConfig(f)
}

var (
	// The flags are matched on the whole command with a leading boundary so
	// that --mmproj and --cache-type-k, which both contain a short flag as a
	// substring, do not answer for -m and -c.
	//
	// Both spellings, because llama.cpp takes both and llama-swap passes the
	// cmd through verbatim. On the short forms alone a config written with
	// --model dropped the model from the advert entirely, and one written with
	// --ctx-size did something worse and silently: Ctx read 0, so the KV term
	// vanished and the reservation was the weights file alone — an
	// under-booking by the adapter that exists to keep the ledger honest
	// (Invariant XI). This machine happens to use short forms everywhere, so
	// nothing on this node would ever have caught it.
	reModelFile = regexp.MustCompile(`(?:^|\s)(?:-m|--model)\s+(\S+)`)
	reCtx       = regexp.MustCompile(`(?:^|\s)(?:-c|--ctx-size)\s+(\d+)`)
	reCtxKey    = regexp.MustCompile(`(?m)^\s*ctx:\s*(\d+)`)
)

// parseConfig reads the four things §8.2 needs out of llama-swap's YAML: the
// model names, each one's context and weights file, and the eviction costs.
//
// ponytail: a line-oriented reader of the subset this file actually uses, not a
// YAML parser. The alternative is a new dependency for a config whose shape is
// fixed by llama-swap's own schema, and the failure mode of being wrong is a
// model that is not advertised (visible on the first Submit) rather than a
// wrong answer. Take gopkg.in/yaml.v3 the day this adapter needs a key that
// nests deeper than two levels.
func parseConfig(r io.Reader) ([]Model, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	macros := map[string]string{}
	vars := map[string]string{}   // matrix.vars: short name -> model name
	evict := map[string]int{}     // matrix.evict_costs: short name -> seconds
	blocks := map[string]string{} // model name -> its whole block, verbatim
	var order []string

	// child is the indent of a section's own keys, learned from the first
	// indented line under each top-level header rather than assumed to be two
	// spaces: YAML says nothing about the width, and a config indented with four
	// parsed as zero models — the adapter then refused to register at all,
	// against a file llama-swap itself reads happily.
	var section, sub, model string
	var child int
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimRight(line, "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent == 0 {
			section, sub, model, child = strings.TrimSuffix(trimmed, ":"), "", "", 0
			continue
		}
		if child == 0 {
			child = indent
		}
		switch {
		case section == "macros" && indent == child:
			if k, v, ok := kv(trimmed); ok {
				macros[k] = v
			}
		case section == "models" && indent == child:
			model = strings.Trim(strings.TrimSuffix(trimmed, ":"), `"' `)
			if _, seen := blocks[model]; !seen && model != "" {
				order = append(order, model)
				blocks[model] = ""
			}
		case section == "models" && model != "":
			blocks[model] += line + "\n"
		case section == "matrix" && indent == child:
			sub = strings.TrimSuffix(trimmed, ":")
		case section == "matrix" && sub == "vars":
			if k, v, ok := kv(trimmed); ok {
				vars[k] = v
			}
		case section == "matrix" && sub == "evict_costs":
			if k, v, ok := kv(trimmed); ok {
				if n, err := strconv.Atoi(v); err == nil {
					evict[k] = n
				}
			}
		}
	}

	// evict_costs is keyed by the short names in matrix.vars, not by model.
	cost := map[string]int{}
	for short, n := range evict {
		if name, ok := vars[short]; ok {
			cost[name] = n
		}
	}

	out := make([]Model, 0, len(order))
	for _, name := range order {
		body := blocks[name]
		for k, v := range macros {
			body = strings.ReplaceAll(body, "${"+k+"}", v)
		}
		m := Model{Name: name, SwapCost: cost[name]}
		if g := reModelFile.FindStringSubmatch(body); g != nil {
			m.Path = g[1]
		}
		if g := reCtx.FindStringSubmatch(body); g != nil {
			m.Ctx, _ = strconv.Atoi(g[1])
		}
		if g := reCtxKey.FindStringSubmatch(body); g != nil {
			m.Ctx, _ = strconv.Atoi(g[1])
		}
		out = append(out, m)
	}
	return out, nil
}

// kv splits "key: value", dropping a trailing comment and surrounding quotes.
// A folded scalar ("cmd: >") has no value and is not one.
//
// ponytail: which means a macro *written* as a folded block is not read, and any
// ${name} referring to it survives unexpanded into the model's path — the model
// is then unsizeable and skipped with a warning rather than advertised wrong.
// Read the continuation lines the day a real config defines a macro that way.
func kv(line string) (string, string, bool) {
	k, v, ok := strings.Cut(line, ":")
	if !ok {
		return "", "", false
	}
	if i := strings.Index(v, " #"); i >= 0 {
		v = v[:i]
	}
	v = strings.Trim(strings.TrimSpace(v), `"'`)
	if v == "" || v == ">" || v == "|" {
		return "", "", false
	}
	return strings.Trim(strings.TrimSpace(k), `"'`), v, true
}
