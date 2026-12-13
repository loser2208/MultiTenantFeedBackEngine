// Package synth generates SYNTHETIC customer feedback for demos, load tests and smoke tests.
// It is template-generated, so it must never be used for accuracy claims (a model scoring
// well on text produced from these templates proves nothing). Accuracy is measured on a
// public human-written dataset instead (see docs/EVAL.md).
package synth

import (
	"fmt"
	"math/rand/v2"
	"strings"

	"tributary/internal/tenant"
)

// Taxonomy is a default SaaS feedback taxonomy for demos.
var Taxonomy = []tenant.Category{
	{Name: "billing", Description: "Invoices, charges, refunds, payment methods, failed or double charges."},
	{Name: "pricing", Description: "Cost of plans, discounts, value for money, seat-based pricing complaints."},
	{Name: "bug", Description: "Something is broken: errors, crashes, wrong data, features not working as designed."},
	{Name: "performance", Description: "Slowness, timeouts, lag, long load times, high resource usage."},
	{Name: "feature_request", Description: "Requests for new capabilities or improvements to existing ones."},
	{Name: "integrations", Description: "Connecting with third-party tools: Slack, Salesforce, Jira, Zapier, APIs, webhooks."},
	{Name: "onboarding", Description: "Getting started, setup, documentation, tutorials, first-run experience."},
	{Name: "account_access", Description: "Login, SSO, passwords, 2FA, permissions, being locked out."},
}

var templates = map[string][]string{
	"billing": {
		"I was charged twice for the {plan} plan this month, please refund one",
		"my card keeps getting declined when I try to pay the invoice",
		"where can I download invoices for {month}? finance needs them",
		"we cancelled but still got billed for {n} seats",
		"the invoice shows the wrong company address and VAT number",
	},
	"pricing": {
		"the {plan} plan is too expensive for a team of {n}",
		"per-seat pricing makes no sense for occasional users",
		"would love an annual discount, monthly pricing is steep",
		"great value for money compared to what we used before",
		"pricing page is confusing, not sure which tier we need",
	},
	"bug": {
		"the {feature} page crashes whenever I click save",
		"export to CSV gives an empty file since yesterday",
		"getting a 500 error when opening {feature}",
		"dashboard shows wrong numbers after the latest update",
		"{feature} stopped working on Safari, buttons do nothing",
	},
	"performance": {
		"{feature} takes forever to load, like 30 seconds",
		"the app is really slow when we have more than {n} projects",
		"search times out on large workspaces",
		"everything lags since the redesign, typing is delayed",
		"reports used to be instant, now they spin for minutes",
	},
	"feature_request": {
		"it would be great to have dark mode",
		"please add bulk edit for {feature}",
		"can you support custom fields on {feature}?",
		"we need scheduled reports sent by email every {month}",
		"wish there was an undo button for deletes",
	},
	"integrations": {
		"the {tool} integration stopped syncing new tickets",
		"do you have a webhook for when {feature} changes?",
		"connecting {tool} fails with an auth error",
		"love the {tool} integration, saves us hours",
		"API rate limits are too low for our {tool} sync",
	},
	"onboarding": {
		"setup was confusing, the docs skip the first step",
		"would love a tutorial video for {feature}",
		"onboarding checklist was super helpful, thanks",
		"took us a week to figure out how to invite the team",
		"the getting started guide links are broken",
	},
	"account_access": {
		"can't log in with SSO since this morning",
		"password reset email never arrives",
		"2FA codes are rejected even though they are correct",
		"I got locked out after changing my email",
		"admins can't change member permissions on {plan}",
	},
}

var slots = map[string][]string{
	"{plan}":    {"Starter", "Pro", "Business", "Enterprise"},
	"{month}":   {"March", "April", "May", "June", "quarter"},
	"{n}":       {"5", "12", "40", "200", "1000"},
	"{feature}": {"reports", "dashboard", "settings", "timeline", "inbox", "analytics"},
	"{tool}":    {"Slack", "Salesforce", "Jira", "Zendesk", "HubSpot", "Zapier"},
}

var suffixes = []string{"", "", "", " :(", " thanks!", " this is really frustrating", " any update?", " great product otherwise"}

// Item is one synthetic feedback text with its generating category.
type Item struct {
	Text     string
	Category string
}

// Generator produces feedback. Weights skew volume toward some categories, like real data.
type Generator struct {
	r       *rand.Rand
	cats    []string
	weights []float64
	total   float64
	unique  bool
	n       int
}

// New returns a generator. unique=true appends a counter so texts never repeat (to defeat
// the classification cache in load tests); false lets duplicates occur naturally.
func New(seed uint64, unique bool) *Generator {
	g := &Generator{r: rand.New(rand.NewPCG(seed, seed*31+7)), unique: unique}
	w := map[string]float64{"bug": 5, "performance": 3, "feature_request": 4, "billing": 2, "pricing": 1.5, "integrations": 2, "onboarding": 1, "account_access": 1.5}
	for _, c := range Taxonomy {
		g.cats = append(g.cats, c.Name)
		g.weights = append(g.weights, w[c.Name])
		g.total += w[c.Name]
	}
	return g
}

func (g *Generator) Next() Item {
	x := g.r.Float64() * g.total
	cat := g.cats[len(g.cats)-1]
	for i, w := range g.weights {
		if x < w {
			cat = g.cats[i]
			break
		}
		x -= w
	}
	ts := templates[cat]
	text := ts[g.r.IntN(len(ts))]
	for slot, vals := range slots {
		for strings.Contains(text, slot) {
			text = strings.Replace(text, slot, vals[g.r.IntN(len(vals))], 1)
		}
	}
	text += suffixes[g.r.IntN(len(suffixes))]
	g.n++
	if g.unique {
		text += fmt.Sprintf(" (ref #%d)", g.n)
	}
	return Item{Text: text, Category: cat}
}
