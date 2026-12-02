"""Application configuration powered by Pydantic settings."""

from functools import lru_cache
from datetime import date, datetime

from typing import Literal, Optional

from pydantic import AliasChoices, AnyUrl, Field, SecretStr, PostgresDsn, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
	"""Central place for environment-driven configuration."""

	model_config = SettingsConfigDict(
		env_file=".env",
		env_file_encoding="utf-8",
		case_sensitive=False,
		extra="ignore",
	)

	# API Keys
	anthropic_api_key: SecretStr = Field(..., env="ANTHROPIC_API_KEY")
	firecrawl_api_key: SecretStr = Field(..., env="FIRECRAWL_API_KEY")
	court_listener_api_key: SecretStr = Field(..., env="COURT_LISTENER_API_KEY")
	# FRED (Federal Reserve Economic Data) — free key at https://fred.stlouisfed.org/docs/api/api_key.html
	fred_api_key: Optional[SecretStr] = Field(default=None, env="FRED_API_KEY")
	# Census Bureau ACS API — free key at https://api.census.gov/data/key_signup.html
	census_api_key: Optional[SecretStr] = Field(default=None, env="CENSUS_API_KEY")
	# Sentry error tracking (src/utils/sentry.py). Unset = nothing is sent; the error is still logged. Only the
	# errors code sends explicitly go to Sentry (e.g. an unset lending Slack channel), never every error log line.
	sentry_dsn: Optional[SecretStr] = Field(default=None, env="SENTRY_DSN")
	sentry_environment: str = Field(default="production", env="SENTRY_ENVIRONMENT")

	# Property-matching LLM tiebreak. When False, borderline name matches
	# (rapidfuzz 80-94) are NOT sent to Claude; matching falls back to pure
	# score-based tiering (auto_match / review_min in config/matching.py).
	llm_match_enabled: bool = Field(default=False, env="LLM_MATCH_ENABLED")

	# Telnyx (phone deliverability sampler — carrier / line-type lookup)
	telnyx_api_key: Optional[SecretStr] = Field(default=None, env="TELNYX_API_KEY")
	telnyx_lookup_type: str = Field(default="carrier", env="TELNYX_LOOKUP_TYPE")
	phone_sample_size: int = Field(default=200, env="PHONE_SAMPLE_SIZE")
	phone_sample_mobile_alert_pct: float = Field(
		default=70.0, env="PHONE_SAMPLE_MOBILE_ALERT_PCT"
	)

	debug: bool = Field(default=True, env="DEBUG")

	@field_validator("debug", mode="before")
	@classmethod
	def _coerce_debug(cls, value):
		if isinstance(value, str):
			normalized = value.strip().lower()
			if normalized in {"release", "prod", "production"}:
				return False
			if normalized in {"dev", "development"}:
				return True
		return value

	# Set to true in local/staging environments to expose the /dev admin route.
	# Keep false (or unset) in production — the /api/admin/dev/ping endpoint
	# returns 403 when this is false, which blocks the DevPage from rendering.
	dev_tools_enabled: bool = Field(default=False, env="DEV_TOOLS_ENABLED")


	# 2Captcha — reCAPTCHA solving service (optional, used by Pinellas evictions scraper)
	twocaptcha_api_key: Optional[SecretStr] = Field(default=None, env="TWOCAPTCHA_API_KEY")

	# Oxylabs proxy (optional — used by foreclosure + tax delinquency scrapers)
	oxylabs_username: Optional[str] = Field(default=None, env="OXYLABS_USERNAME")
	oxylabs_password: Optional[SecretStr] = Field(default=None, env="OXYLABS_PASSWORD")
	oxylabs_rotate: bool = Field(default=False, env="OXYLABS_ROTATE")

	# GoHighLevel CRM integration (optional — feature disabled if not set)
	ghl_api_key: Optional[SecretStr] = Field(default=None, env="GHL_API_KEY")
	ghl_location_id: Optional[str] = Field(default=None, env="GHL_LOCATION_ID")
	ghl_pipeline_id: Optional[str] = Field(default=None, env="GHL_PIPELINE_ID")
	# Stage IDs within the GHL pipeline (map to urgency levels)
	ghl_stage_immediate: Optional[str] = Field(default=None, env="GHL_STAGE_IMMEDIATE")
	ghl_stage_high: Optional[str] = Field(default=None, env="GHL_STAGE_HIGH")
	ghl_stage_medium: Optional[str] = Field(default=None, env="GHL_STAGE_MEDIUM")
	# M1 subscriber pipeline stages
	ghl_stage_paid_subscriber: Optional[str] = Field(default=None, env="GHL_STAGE_PAID_SUBSCRIBER")   # stage 5
	ghl_stage_churned: Optional[str] = Field(default=None, env="GHL_STAGE_CHURNED")                   # stage 7
	# Set to false to disable all GHL pushes (e.g. bulk rescores)
	ghl_push_enabled: bool = Field(default=True, env="GHL_PUSH_ENABLED")
	# Subscriber-context custom field IDs (create in GHL → Settings → Custom Fields, then add IDs here)
	ghl_cf_fa_tier: Optional[str] = Field(default=None, env="GHL_CF_FA_TIER")
	ghl_cf_fa_zip: Optional[str] = Field(default=None, env="GHL_CF_FA_ZIP")
	ghl_cf_fa_founding: Optional[str] = Field(default=None, env="GHL_CF_FA_FOUNDING")
	ghl_cf_fa_dashboard_url: Optional[str] = Field(default=None, env="GHL_CF_FA_DASHBOARD_URL")
	# UTM attribution custom fields (Part 2 — GA4/UTM tracking spec)
	ghl_cf_utm_source: Optional[str] = Field(default=None, env="GHL_CF_UTM_SOURCE")
	ghl_cf_utm_medium: Optional[str] = Field(default=None, env="GHL_CF_UTM_MEDIUM")
	ghl_cf_utm_campaign: Optional[str] = Field(default=None, env="GHL_CF_UTM_CAMPAIGN")
	ghl_cf_utm_content: Optional[str] = Field(default=None, env="GHL_CF_UTM_CONTENT")
	ghl_cf_utm_term: Optional[str] = Field(default=None, env="GHL_CF_UTM_TERM")
	ghl_cf_utm_landing_path: Optional[str] = Field(default=None, env="GHL_CF_UTM_LANDING_PATH")
	ghl_cf_utm_referrer: Optional[str] = Field(default=None, env="GHL_CF_UTM_REFERRER")

	# GA4 Measurement Protocol (Part 3 — server-side purchase event from Stripe webhook)
	# API secret generated in GA4 → Admin → Data Streams → Measurement Protocol API secrets
	ga4_measurement_id: str = Field(default="G-LJJ4W7082K", env="GA4_MEASUREMENT_ID")
	ga4_api_secret: Optional[SecretStr] = Field(default=None, env="GA4_API_SECRET")

	# Instantly.ai email campaign integration (optional — feature disabled if not set)
	instantly_api_key: Optional[SecretStr] = Field(default=None, env="INSTANTLY_API_KEY")
	instantly_base_url: str = Field(default="https://api.instantly.ai", env="INSTANTLY_BASE_URL")
	instantly_enabled: bool = Field(default=True, env="INSTANTLY_ENABLED")

	# Instantly webhook receiver (WP-T2-1 go-live review, 2026-09) — Instantly's
	# webhook registration UI lets a custom header be attached to every delivery;
	# set this to whatever value is configured there so /webhooks/instantly can
	# reject deliveries that don't carry it. Unset = the endpoint fails closed
	# (rejects everything) rather than accepting unauthenticated bounce claims.
	instantly_webhook_secret: Optional[SecretStr] = Field(default=None, env="INSTANTLY_WEBHOOK_SECRET")

	# Non-buyer nurture — shared Instantly campaign. Per the 2026-07-22 domain
	# decision this shares the same warmed mailbox as the DBPR cold campaign
	# (leads@forcedactionleads.com), not a separate dedicated domain — see
	# scripts/create_non_buyer_nurture_campaign.py's DOMAIN DECISION note.
	non_buyer_nurture_campaign_id: Optional[str] = Field(default=None, env="NON_BUYER_NURTURE_CAMPAIGN_ID")
	# Max leads enrolled per daily sweep. NOT netted against the DBPR cold
	# campaign's own daily_limit on the same mailbox — set both together so
	# their sum stays under the mailbox's overall send ceiling.
	non_buyer_nurture_daily_cap: int = Field(default=25, env="NON_BUYER_NURTURE_DAILY_CAP")

	# Abandoned-checkout recovery (Task 7). Off by default — the sweep captures
	# and ages rows but sends nothing until this is enabled after review.
	checkout_recovery_enabled: bool = Field(default=False, env="CHECKOUT_RECOVERY_ENABLED")
	# E3 — only prompt for testimonial/referral asks on deal wins recorded after
	# the feature's go-live date. Closed ticket explicitly deferred historical
	# backfill; default to the implementation ship date.
	deal_win_testimonial_go_live_at: date = Field(
		default=date(2026, 7, 28),
		env="DEAL_WIN_TESTIMONIAL_GO_LIVE_AT",
	)
	# Lead-pack recovery targets EXISTING paying subscribers who abandon a $99
	# add-on — a different (dunning) motion from prospect cart recovery. Off by
	# default so enabling checkout_recovery_enabled does NOT start emailing
	# paying customers. Flip only if we deliberately want to dun add-on abandons.
	checkout_recovery_lead_pack_enabled: bool = Field(default=False, env="CHECKOUT_RECOVERY_LEAD_PACK_ENABLED")

	# Stripe — set STRIPE_TEST_MODE=true to use test credentials/prices instead of live
	stripe_test_mode: bool = Field(default=False, env="STRIPE_TEST_MODE")

	# Live credentials
	stripe_secret_key: Optional[SecretStr] = Field(default=None, env="STRIPE_SECRET_KEY")
	stripe_webhook_secret: Optional[SecretStr] = Field(default=None, env="STRIPE_WEBHOOK_SECRET")
	stripe_publishable_key: Optional[str] = Field(default=None, env="STRIPE_PUBLISHABLE_KEY")

	# Test credentials
	stripe_test_secret_key: Optional[SecretStr] = Field(default=None, env="STRIPE_TEST_SECRET_KEY")
	stripe_test_webhook_secret: Optional[SecretStr] = Field(default=None, env="STRIPE_TEST_WEBHOOK_SECRET")
	stripe_test_publishable_key: Optional[str] = Field(default=None, env="STRIPE_TEST_PUBLISHABLE_KEY")

	# Live price IDs
	stripe_price_starter_founding: Optional[str] = Field(default=None, env="STRIPE_PRICE_STARTER_FOUNDING")
	stripe_price_starter_regular: Optional[str] = Field(default=None, env="STRIPE_PRICE_STARTER_REGULAR")
	stripe_price_pro_founding: Optional[str] = Field(default=None, env="STRIPE_PRICE_PRO_FOUNDING")
	stripe_price_pro_regular: Optional[str] = Field(default=None, env="STRIPE_PRICE_PRO_REGULAR")
	stripe_price_starter_annual: Optional[str] = Field(default=None, env="STRIPE_PRICE_STARTER_ANNUAL")
	stripe_price_pro_annual: Optional[str] = Field(default=None, env="STRIPE_PRICE_PRO_ANNUAL")
	stripe_price_desk_setup: Optional[str] = Field(default=None, env="STRIPE_PRICE_DESK_SETUP")
	stripe_price_desk_monthly: Optional[str] = Field(default=None, env="STRIPE_PRICE_DESK_MONTHLY")
	stripe_price_founder_monthly: Optional[str] = Field(default=None, env="STRIPE_PRICE_FOUNDER_MONTHLY")
	stripe_price_founder_annual: Optional[str] = Field(default=None, env="STRIPE_PRICE_FOUNDER_ANNUAL")
	stripe_price_lead_pack: Optional[str] = Field(default=None, env="STRIPE_PRICE_LEAD_PACK")
	# Task 7 / ADR 0032 — premium insurance-distress segment pack. Price set by Josh in Stripe.
	stripe_price_insurance_distress_pack: Optional[str] = Field(default=None, env="STRIPE_PRICE_INSURANCE_DISTRESS_PACK")
	stripe_price_hot_lead_unlock: Optional[str] = Field(default=None, env="STRIPE_PRICE_HOT_LEAD_UNLOCK")
	# Kill switch for the $150/$99 hot lead unlock checkout. Metadata now
	# propagates to the PaymentIntent (payment_intent_data in
	# create_hot_lead_unlock_link) and fulfillment routes through
	# _on_lead_unlock_payment, so the product is enabled by default.
	hot_lead_unlock_enabled: bool = Field(default=True, env="HOT_LEAD_UNLOCK_ENABLED")
	# 2B: Wallet tiers
	stripe_price_wallet_starter: Optional[str] = Field(default=None, env="STRIPE_PRICE_WALLET_STARTER")
	stripe_price_wallet_growth: Optional[str] = Field(default=None, env="STRIPE_PRICE_WALLET_GROWTH")
	stripe_price_wallet_power: Optional[str] = Field(default=None, env="STRIPE_PRICE_WALLET_POWER")
	# 2B: New subscription tiers
	stripe_price_data_only: Optional[str] = Field(default=None, env="STRIPE_PRICE_DATA_ONLY")
	stripe_price_autopilot_lite: Optional[str] = Field(default=None, env="STRIPE_PRICE_AUTOPILOT_LITE")
	stripe_price_autopilot_pro: Optional[str] = Field(default=None, env="STRIPE_PRICE_AUTOPILOT_PRO")
	stripe_price_annual_lock: Optional[str] = Field(default=None, env="STRIPE_PRICE_ANNUAL_LOCK")
	stripe_price_auto_mode: Optional[str] = Field(default=None, env="STRIPE_PRICE_AUTO_MODE")
	hold_deposit_price_id: str = Field(default="", env="HOLD_DEPOSIT_PRICE_ID")
	stripe_test_price_hold_deposit: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_HOLD_DEPOSIT")
	stripe_price_partner: Optional[str] = Field(default=None, env="STRIPE_PRICE_PARTNER")
	# 2B: Bundles
	stripe_price_bundle_weekend: Optional[str] = Field(default=None, env="STRIPE_PRICE_BUNDLE_WEEKEND")
	stripe_price_bundle_storm: Optional[str] = Field(default=None, env="STRIPE_PRICE_BUNDLE_STORM")
	stripe_price_bundle_zip_booster: Optional[str] = Field(default=None, env="STRIPE_PRICE_BUNDLE_ZIP_BOOSTER")
	stripe_price_bundle_monthly_reload: Optional[str] = Field(default=None, env="STRIPE_PRICE_BUNDLE_MONTHLY_RELOAD")
	# Stage 5: Premium credits (cash retail prices — credits path uses CREDIT_COSTS)
	stripe_price_premium_report: Optional[str] = Field(default=None, env="STRIPE_PRICE_PREMIUM_REPORT")
	stripe_price_premium_brief: Optional[str] = Field(default=None, env="STRIPE_PRICE_PREMIUM_BRIEF")
	stripe_price_premium_transfer: Optional[str] = Field(default=None, env="STRIPE_PRICE_PREMIUM_TRANSFER")
	stripe_price_premium_byol: Optional[str] = Field(default=None, env="STRIPE_PRICE_PREMIUM_BYOL")
	# Stage 12: White-label + Bankruptcy
	stripe_price_wl_standard: Optional[str] = Field(default=None, env="STRIPE_PRICE_WL_STANDARD")
	stripe_price_wl_premium: Optional[str] = Field(default=None, env="STRIPE_PRICE_WL_PREMIUM")
	stripe_price_bankruptcy_alerts: Optional[str] = Field(default=None, env="STRIPE_PRICE_BANKRUPTCY_ALERTS")
	# Supplier Intelligence Foundation — 3 tiers ($497/$997/$1,497 /mo)
	stripe_price_supplier_intel_foundation: Optional[str] = Field(default=None, env="STRIPE_PRICE_SUPPLIER_INTEL_FOUNDATION")
	stripe_price_supplier_intel_standard:   Optional[str] = Field(default=None, env="STRIPE_PRICE_SUPPLIER_INTEL_STANDARD")
	stripe_price_supplier_intel_premium:    Optional[str] = Field(default=None, env="STRIPE_PRICE_SUPPLIER_INTEL_PREMIUM")
	stripe_test_price_supplier_intel_foundation: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_SUPPLIER_INTEL_FOUNDATION")
	stripe_test_price_supplier_intel_standard:   Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_SUPPLIER_INTEL_STANDARD")
	stripe_test_price_supplier_intel_premium:    Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_SUPPLIER_INTEL_PREMIUM")

	# ICP-scoped pricing — expansion ICPs each have their own Stripe price
	stripe_price_icp_rei_investor:       Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_REI_INVESTOR")
	stripe_price_icp_insurance_adjuster: Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_INSURANCE_ADJUSTER")
	stripe_price_icp_hard_money_lender:  Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_HARD_MONEY_LENDER")
	stripe_price_icp_property_manager:   Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_PROPERTY_MANAGER")
	stripe_price_icp_bankruptcy_attorney:Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_BANKRUPTCY_ATTORNEY")
	stripe_price_icp_title_company:      Optional[str] = Field(default=None, env="STRIPE_PRICE_ICP_TITLE_COMPANY")
	stripe_test_price_icp_rei_investor:       Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_REI_INVESTOR")
	stripe_test_price_icp_insurance_adjuster: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_INSURANCE_ADJUSTER")
	stripe_test_price_icp_hard_money_lender:  Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_HARD_MONEY_LENDER")
	stripe_test_price_icp_property_manager:   Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_PROPERTY_MANAGER")
	stripe_test_price_icp_bankruptcy_attorney:Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_BANKRUPTCY_ATTORNEY")
	stripe_test_price_icp_title_company:      Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ICP_TITLE_COMPANY")

	# Referral Core Loop
	referral_free_month_coupon_id: Optional[str] = Field(default=None, env="REFERRAL_FREE_MONTH_COUPON_ID")

	# T-B12-07: Tier3 win-back zip_held offer — 50% off the return month.
	# Applied as a Stripe coupon at checkout session creation when a valid
	# winback_offers token accompanies the request (PR #172 review fix).
	winback_50_off_coupon_id: Optional[str] = Field(default=None, env="WINBACK_50_OFF_COUPON_ID")

	# Stage 12: Bankruptcy Filing Alert product ($297/mo). Shares the common
	# Stripe webhook endpoint + signing secret (active_stripe_webhook_secret) —
	# events are routed by product in stripe_webhooks.handle_webhook.
	stripe_price_bankruptcy_alerts: Optional[str] = Field(default=None, env="STRIPE_PRICE_BANKRUPTCY_ALERTS")
	stripe_test_price_bankruptcy_alerts: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BANKRUPTCY_ALERTS")
	# Delay (minutes) after a new signup before the bankruptcy-alert invite email
	# is sent. The signup path schedules it; the invite-sweep cron sends it.
	bankruptcy_invite_delay_minutes: int = Field(default=30, env="BANKRUPTCY_INVITE_DELAY_MINUTES")

	# Test price IDs
	stripe_test_price_starter_founding: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_STARTER_FOUNDING")
	stripe_test_price_starter_regular: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_STARTER_REGULAR")
	stripe_test_price_pro_founding: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PRO_FOUNDING")
	stripe_test_price_pro_regular: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PRO_REGULAR")
	stripe_test_price_starter_annual: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_STARTER_ANNUAL")
	stripe_test_price_pro_annual: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PRO_ANNUAL")
	stripe_test_price_desk_setup: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_DESK_SETUP")
	stripe_test_price_desk_monthly: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_DESK_MONTHLY")
	# Not read by get_price_id_for_checkout (founder resolves via plans.stripe_price_id,
	# not this env var) — kept for mapping-table parity with every other tier only.
	stripe_test_price_founder_monthly: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_FOUNDER_MONTHLY")
	stripe_test_price_founder_annual: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_FOUNDER_ANNUAL")
	stripe_test_price_lead_pack: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_LEAD_PACK")
	stripe_test_price_insurance_distress_pack: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_INSURANCE_DISTRESS_PACK")
	stripe_test_price_hot_lead_unlock: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_HOT_LEAD_UNLOCK")
	# 2B test prices
	stripe_test_price_wallet_starter: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WALLET_STARTER")
	stripe_test_price_wallet_growth: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WALLET_GROWTH")
	stripe_test_price_wallet_power: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WALLET_POWER")
	stripe_test_price_data_only: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_DATA_ONLY")
	stripe_test_price_autopilot_lite: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_AUTOPILOT_LITE")
	stripe_test_price_autopilot_pro: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_AUTOPILOT_PRO")
	stripe_test_price_annual_lock: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_ANNUAL_LOCK")
	stripe_test_price_auto_mode: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_AUTO_MODE")
	stripe_test_price_partner: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PARTNER")
	stripe_test_price_bundle_weekend: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BUNDLE_WEEKEND")
	stripe_test_price_bundle_storm: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BUNDLE_STORM")
	stripe_test_price_bundle_zip_booster: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BUNDLE_ZIP_BOOSTER")
	stripe_test_price_bundle_monthly_reload: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BUNDLE_MONTHLY_RELOAD")
	# Stage 5: Premium credits — test prices
	stripe_test_price_premium_report: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PREMIUM_REPORT")
	stripe_test_price_premium_brief: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PREMIUM_BRIEF")
	stripe_test_price_premium_transfer: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PREMIUM_TRANSFER")
	stripe_test_price_premium_byol: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_PREMIUM_BYOL")
	# Stage 12: White-label + Bankruptcy — test prices
	stripe_test_price_wl_standard: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WL_STANDARD")
	stripe_test_price_wl_premium: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WL_PREMIUM")
	stripe_test_price_bankruptcy_alerts: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_BANKRUPTCY_ALERTS")

	clay_dbpr_webhook_url: Optional[str] = Field(default=None, env="CLAY_DBPR_WEBHOOK_URL")

	# DBPR contractor registry — comma-separated county_ids to filter to
	# (e.g. "hillsborough,pinellas,polk"). Empty (default) falls back to
	# hillsborough,pinellas. Unrecognized county_ids are skipped with a
	# warning at run time, not raised.
	dbpr_target_counties: str = Field(default="", env="DBPR_TARGET_COUNTIES")

	# Cora reply-mailbox ingestion (Gmail API, service account + domain-wide
	# delegation, gmail.readonly scope only). Both must be set for
	# src.agents.cora.ingestion.reply_mailbox_poller to activate — absent
	# either one, it silently no-ops every poll rather than raising.
	cora_gmail_service_account_key_path: Optional[str] = Field(default=None, env="CORA_GMAIL_SERVICE_ACCOUNT_KEY_PATH")
	cora_reply_mailbox_address: Optional[str] = Field(default=None, env="CORA_REPLY_MAILBOX_ADDRESS")
	# WP-T2-6 Addendum 2 (2026-09-22): Backflip's notifications go to Josh's
	# own mailbox, NOT Cora's shared leads@forcedactionleads.com (that
	# assumption -- see the original comment here through 2026-09-22's git
	# history -- was never confirmed and does not hold up: Cora's mailbox
	# catches replies to Forced Action's OWN outbound marketing emails;
	# Backflip is a third-party platform Josh personally registered with,
	# so its notifications go wherever HIS Backflip account is registered
	# to. Read via a Gmail App Password + IMAP (src/agents/reply_concierge/
	# backflip_mailbox_poller.py), the same mechanism the separate Banks
	# project uses for the identical problem (reading one person's own
	# real inbox -- domain-wide delegation cannot reach a personal mailbox
	# at all, there is no Workspace admin to grant it against).
	# Placeholder pending final address confirmation (may end up being a
	# company address rather than personal) -- the mechanism is correct
	# either way, only the configured address would change.
	fa_max_backflip_mailbox_email: Optional[str] = Field(
		default=None, env="FA_MAX_BACKFLIP_MAILBOX_EMAIL"
	)
	fa_max_backflip_mailbox_app_password: Optional[SecretStr] = Field(
		default=None, env="FA_MAX_BACKFLIP_MAILBOX_APP_PASSWORD"
	)
	# Backflip's own notification sender -- now consumed by
	# backflip_mailbox_poller.py, not reply_mailbox_poller.py (that branch
	# was removed in Addendum 2; see its git history for why). Accepts
	# either a bare domain ("backflip.com", matches any sender on it) or a
	# full address ("notify@backflip.com", matches only that one exact
	# sender -- narrower, useful when the poll mailbox and the sender
	# share a domain, e.g. Gmail-to-Gmail in dev/test). No default -- the
	# poller no-ops until this and the two fields above are all set.
	fa_max_backflip_notification_sender_domain: Optional[str] = Field(
		default=None, env="FA_MAX_BACKFLIP_NOTIFICATION_SENDER_DOMAIN"
	)
	# "whale" = Hunter→buyer_entity flow (default). "dbpr_storm" = Aug blitz targeting
	# storm/restoration contractors from dbpr_contacts. Flip in env, no code deploy.
	cora_target_mode: str = Field(default="whale", env="CORA_TARGET_MODE")

	# OFR mortgage-broker ingestion (WP-W0-1 Pool 3)
	# Fully automated monthly pull: download the OFR "Ch 494 Businesses -
	# NMLS (MBR-MBRB)" zip, unzip, load into ofr_mortgage_brokers. Disabled by
	# default; set OFR_BROKER_ENABLED=true in production once the prod box can
	# reach flofr.gov. URL is the direct zip download (copied from the OFR
	# Registration Data Download page).
	ofr_broker_enabled: bool = Field(default=False, env="OFR_BROKER_ENABLED")
	ofr_broker_download_url: Optional[str] = Field(default=None, env="OFR_BROKER_DOWNLOAD_URL")

	# OFR individual Loan Originator (LO) ingestion — List 4 "brokers and LOs" (flagged gap,
	# WP-W0-1). Split across 3 monthly zips by surname range (A-I, J-R, S-Z) at
	# real.flofr.com/Public/LO/. Disabled by default — NOT yet wired into Pool 3's
	# extraction; loader-only until the client confirms LOs are in scope for launch.
	ofr_lo_enabled: bool = Field(default=False, env="OFR_LO_ENABLED")
	ofr_lo_download_url_ai: Optional[str] = Field(default=None, env="OFR_LO_DOWNLOAD_URL_AI")
	ofr_lo_download_url_jr: Optional[str] = Field(default=None, env="OFR_LO_DOWNLOAD_URL_JR")
	ofr_lo_download_url_sz: Optional[str] = Field(default=None, env="OFR_LO_DOWNLOAD_URL_SZ")

	# PropertyRadar ingestion adapter (Developer 1)
	# Solo plan: 10,000 export credits/month. Purchase=0 counts are free and
	# never billed. Set property_radar_mode="fake" (default) in tests/local;
	# "live" in production with a real key.
	property_radar_api_key: Optional[SecretStr] = Field(default=None, env="PROPERTY_RADAR_API_KEY")
	property_radar_enabled: bool = Field(default=False, env="PROPERTY_RADAR_ENABLED")
	property_radar_mode: str = Field(default="fake", env="PROPERTY_RADAR_MODE")
	# Hard cap per pull run — refuses to purchase more than this many records
	# in a single invocation regardless of remaining monthly allowance. Prevents
	# a runaway backlog from draining the monthly budget in one shot.
	property_radar_per_run_cap: int = Field(default=5000, env="PROPERTY_RADAR_PER_RUN_CAP")
	# Cora P3.1 statewide activation, off by default so a deploy changes nothing: the runner cron lines
	# (Florida + Georgia, every campaign, live Tracerfy trace), the calling-pool bridge cron line and the
	# 5.5-month maturity window. While false, only the daily Florida maturity pull runs, as before.
	property_radar_statewide_enabled: bool = Field(default=False, env="PROPERTY_RADAR_STATEWIDE_ENABLED")
	# Hard cap per calendar month (UTC) across every state and campaign: a pull that would take
	# the month's exports_consumed past it is refused. Default = the Solo plan's 10,000 credits.
	property_radar_monthly_cap: int = Field(default=10000, env="PROPERTY_RADAR_MONTHLY_CAP")
	# Day of the month (1-28, UTC) the PropertyRadar plan resets. The monthly cap counts exports from the latest such
	# day; the default 1 is the calendar month.
	property_radar_billing_day: int = Field(default=1, ge=1, le=28, env="PROPERTY_RADAR_BILLING_DAY")


	# ── Mode-aware helpers ────────────────────────────────────────────────────
	# Use these everywhere instead of accessing live/test fields directly.

	@property
	def active_stripe_secret_key(self) -> Optional[SecretStr]:
		return self.stripe_test_secret_key if self.stripe_test_mode else self.stripe_secret_key

	@property
	def active_stripe_webhook_secret(self) -> Optional[SecretStr]:
		return self.stripe_test_webhook_secret if self.stripe_test_mode else self.stripe_webhook_secret

	@property
	def active_stripe_publishable_key(self) -> Optional[str]:
		return self.stripe_test_publishable_key if self.stripe_test_mode else self.stripe_publishable_key

	@property
	def active_hold_deposit_price_id(self) -> Optional[str]:
		"""Mode-aware $97 hold-deposit price: test price in test mode, else live."""
		if self.stripe_test_mode:
			return self.stripe_test_price_hold_deposit
		return self.hold_deposit_price_id or None

	def active_stripe_price(self, name: str) -> Optional[str]:
		"""Return the mode-aware price ID for a given price name (e.g. 'lead_pack', 'starter_founding')."""
		if self.stripe_test_mode:
			return getattr(self, f"stripe_test_price_{name}", None)
		return getattr(self, f"stripe_price_{name}", None)

	# Founding subscriber spot limit (default 10, changeable without redeploy)
	founding_spot_limit: int = Field(default=10, env="FOUNDING_SPOT_LIMIT")

	# Grace period after subscription deletion — 7 days lets payment_failure_day5 trigger fire.
	# Set GRACE_PERIOD_HOURS=0.017 (≈1 min) for rapid local testing.
	grace_period_hours: float = Field(default=168.0, env="GRACE_PERIOD_HOURS")

	# Alert deduplication — suppress repeat alerts for the same failure within this window
	alert_cooldown_hours: float = Field(default=4.0, env="ALERT_COOLDOWN_HOURS")

	# Demo booking link — sent via SMS when prospect requests a demo on the call
	demo_calendly_url: Optional[str] = Field(default=None, env="DEMO_CALENDLY_URL")

	# Application base URL — used for Stripe return/success URLs
	app_base_url: str = Field(
		default="http://localhost:8000",
		env="APP_BASE_URL",
		description="Public base URL of this app (e.g. https://app.forcedactionleads.com)",
	)

	# CAN-SPAM footer requirement — placeholder until client supplies the real one
	company_postal_address: str = Field(
		default="Forced Action, Tampa, FL",
		env="COMPANY_POSTAL_ADDRESS",
	)

	# Contact enrichment (M1)
	batch_skip_tracing_api_key: Optional[SecretStr] = Field(default=None, env="BATCH_SKIP_TRACING_API_KEY")
	whitepages_api_key: Optional[SecretStr] = Field(default=None, env="WHITEPAGES_API_KEY")  # deprecated — no-op, kept to avoid breaking existing .env files
	tracerfy_api_key: Optional[SecretStr] = Field(default=None, env="TRACERFY_API_KEY")
	tracerfy_cost_cents: int = Field(default=2, env="TRACERFY_COST_CENTS")
	dnc_recheck_days: int = Field(default=30, env="DNC_RECHECK_DAYS")
	# Multi-heir probate enrichment (default OFF).
	# When True, skip-trace enumerates every named heir from
	# legal_proceedings.meta_data->'heirs' for probate-derived leads instead of
	# only the first heir (secondary_party). Capped at MAX_HEIRS_PER_PROPERTY
	# to bound BatchData spend (200/day quota). Enable only after the audit at
	# `scripts/_probate_multi_heir_audit.py` confirms >20% multi-heir prevalence.
	multi_heir_enrichment_enabled: bool = Field(default=False, env="MULTI_HEIR_ENRICHMENT_ENABLED")
	# Hard-clamped to [1, 10] regardless of env value — bounds BatchData spend so a
	# fat-fingered or pathological large-estate value can't drain the 200/day quota.
	max_heirs_per_property: int = Field(default=5, env="MAX_HEIRS_PER_PROPERTY")

	@field_validator("max_heirs_per_property")
	@classmethod
	def _clamp_max_heirs(cls, v: int) -> int:
		return max(1, min(int(v), 10))
	pdl_api_key: Optional[SecretStr] = Field(default=None, env="PDL_API_KEY")
	idi_api_key: Optional[SecretStr] = Field(default=None, env="IDI_API_KEY")

	# Enrichment cascade costs (ADR 0016 / ADR 0017).
	# batchdata_cost_cents: contracted rate — was wrong at 2¢, corrected to 7¢.
	# tracerfy_advanced_cost_cents: Address-Only pass (trace_type='advanced').
	# Set idi_cost_cents once contracted rate is known (currently key-gated).
	batchdata_cost_cents: int = Field(default=7, env="BATCHDATA_COST_CENTS")
	tracerfy_advanced_cost_cents: int = Field(default=4, env="TRACERFY_ADVANCED_COST_CENTS")

	# Event-driven cascade master switch (ADR 0016).
	# False = nightly batch only; True = consumer fires on every gold_lead_scored event.
	enrichment_cascade_enabled: bool = Field(default=False, env="ENRICHMENT_CASCADE_ENABLED")

	# EnrichmentBatcher flush controls (ADR 0016).
	enrichment_batch_flush_size: int = Field(default=200, env="ENRICHMENT_BATCH_FLUSH_SIZE")
	enrichment_batch_flush_seconds: int = Field(default=120, env="ENRICHMENT_BATCH_FLUSH_SECONDS")

	# A4 — degraded-provider detection. A provider is degraded when its hit rate
	# over `window_hours` falls below its per-provider floor (with a min-sample
	# guard). Floors are placeholders — replace with real healthy rates pulled
	# from enrichment_usage_logs before enabling in production.
	enrichment_anomaly_enabled: bool = Field(default=True, env="ENRICHMENT_ANOMALY_ENABLED")
	enrichment_window_hours: int = Field(default=48, env="ENRICHMENT_WINDOW_HOURS")
	enrichment_min_sample: int = Field(default=30, env="ENRICHMENT_MIN_SAMPLE")
	enrichment_realert_cooldown_hours: int = Field(default=24, env="ENRICHMENT_REALERT_COOLDOWN_HOURS")
	# Floors = ~40% of each provider's 30-day healthy hit rate (measured
	# 2026-06-26 from enrichment_usage_logs): tracerfy mean ~0.50, batchdata
	# mean ~0.035. NOTE: batchdata is a low-volume residual tail with a
	# near-zero rate — a single zero-hit day at/above min_sample WILL trip the
	# 0.02 floor (accepted trade-off; kept monitored by deliberate choice).
	enrichment_provider_floors: dict[str, float] = Field(
		default_factory=lambda: {"tracerfy": 0.20, "batchdata": 0.02}
	)
	# When a provider is flagged degraded, haircut the quality rating
	# (owners.contact_info_confidence_score — the column CDS reads) of that
	# provider's hits inside the window, so a degraded batch can't poison
	# scoring. Feature-flagged + reversible.
	enrichment_degraded_discount_enabled: bool = Field(default=True, env="ENRICHMENT_DEGRADED_DISCOUNT_ENABLED")
	enrichment_degraded_confidence_multiplier: float = Field(default=0.55, env="ENRICHMENT_DEGRADED_CONFIDENCE_MULTIPLIER")

	# Cross-source contact triangulation (ADR 0015).
	# triangulation_enabled — nightly sweep + inline hook compute corroboration
	# and write contact_info_confidence / contactability_detail.
	# cds_use_contactability — CDS reads the tiered contact bonus and the sweep
	# dispatches delta-rescores for changed labels. Keep off until the Stage E
	# shadow-diff has been reviewed (rollout stage 3).
	triangulation_enabled: bool = Field(default=False, env="TRIANGULATION_ENABLED")
	cds_use_contactability: bool = Field(default=False, env="CDS_USE_CONTACTABILITY")

	# Skip trace waterfall behaviour
	skip_trace_confidence_threshold: float = Field(default=0.70, env="SKIP_TRACE_CONFIDENCE_THRESHOLD")
	skip_trace_cost_ceiling_cents: int = Field(default=80, env="SKIP_TRACE_COST_CEILING_CENTS")
	# Hard per-run spend ceiling for any single skip-trace fallback invocation — a
	# backstop independent of the dedup ledger so a future bug cannot run up a large
	# bill. Worst-case projected (every submitted record assumed a hit). Default $10.
	# Vendor-agnostic so Tracerfy/BatchData/PDL fallbacks share it.
	skip_trace_max_run_cost_cents: int = Field(default=1000, env="SKIP_TRACE_MAX_RUN_COST_CENTS")

	# Task 6.2 — Algorithmic Variance Control Layer. Rolling paid-enrichment
	# spend / captured subscription revenue ratio; at or above this, paid
	# provider calls are blocked in favor of the free voter-registry cross
	# match (see src/services/budget_manager.py).
	enrichment_spend_ratio_threshold: float = Field(default=0.25, env="ENRICHMENT_SPEND_RATIO_THRESHOLD")
	enrichment_spend_ratio_window_days: int = Field(default=30, env="ENRICHMENT_SPEND_RATIO_WINDOW_DAYS")

	# SMTP (used by welcome email, payment receipts, grace period alerts)
	smtp_host: Optional[str] = Field(default=None, env="SMTP_HOST")
	smtp_port: int = Field(default=587, env="SMTP_PORT")
	smtp_user: Optional[str] = Field(default=None, env="SMTP_USER")
	smtp_pass: Optional[SecretStr] = Field(default=None, env="SMTP_PASS")
	mandrill_webhook_key: Optional[SecretStr] = Field(default=None, env="MANDRILL_WEBHOOK_KEY")
	email_from: Optional[str] = Field(default=None, env="EMAIL_FROM")  # falls back to smtp_user if not set
	alert_email: Optional[str] = Field(default=None, env="ALERT_EMAIL")  # ops alert recipient
	# QUALITY-v2.2 Q4 — dedicated inbox for the mail-probe canary (decision
	# F11). Falls back to ALERT_EMAIL if unset — but a dedicated address is
	# recommended: this probe sends one email every 5 minutes (288/day).
	canary_mail_to: Optional[str] = Field(default=None, env="CANARY_MAIL_TO")
	report_recipients: Optional[str] = Field(default=None, env="REPORT_RECIPIENTS")  # comma-separated emails for daily/weekly reports
	report_cc_recipients: Optional[str] = Field(default=None, env="REPORT_CC_RECIPIENTS")  # CC'd on every non-CC recipient send (visibility/confirmation)

	# Telnyx SMS — outbound + inbound webhook (replaces Twilio as of the
	# hard-cut migration; see docs/plan: mellow-strolling-fairy.md).
	# `telnyx_api_key` (defined earlier in this file) is the carrier-lookup key
	# for the phone-deliverability sampler. The SMS key is a SEPARATE Telnyx
	# API key so blast radius on a key rotation is contained per-product.
	telnyx_sms_api_key:           Optional[SecretStr] = Field(default=None, env="TELNYX_SMS_API_KEY")
	telnyx_public_key:            Optional[str]       = Field(default=None, env="TELNYX_PUBLIC_KEY")          # Ed25519 webhook verify key (base64)
	telnyx_messaging_profile_id:  Optional[str]       = Field(default=None, env="TELNYX_MESSAGING_PROFILE_ID")
	telnyx_from_number:           Optional[str]       = Field(default=None, env="TELNYX_FROM_NUMBER")          # E.164 sender
	telnyx_voice_app_id:          Optional[str]       = Field(default=None, env="TELNYX_VOICE_APP_ID")          # Voice API Application UUID
	telnyx_sms_enabled:           bool                = Field(default=False, env="TELNYX_SMS_ENABLED")           # master kill-switch (dry-run when False)

	# Sandbox flags — when set, outbound/integration side effects are captured to
	# local tables instead of calling real services. Used for scenario tests.
	telnyx_sandbox: bool = Field(default=False, env="TELNYX_SANDBOX")
	redis_sandbox:  bool = Field(default=False, env="REDIS_SANDBOX")

	# Claude model routing (update model IDs here without touching code)
	claude_haiku_model: str = Field(default="claude-haiku-4-5-20251001", env="CLAUDE_HAIKU_MODEL")
	claude_sonnet_model: str = Field(default="claude-sonnet-4-6", env="CLAUDE_SONNET_MODEL")
	claude_opus_model: str = Field(default="claude-opus-4-7", env="CLAUDE_OPUS_MODEL")

	# Redis (placeholder — provisioned in 2B-2; leave blank locally)
	redis_url: Optional[str] = Field(default=None, env="REDIS_URL")  # e.g. redis://localhost:6379/0

	# Revenue Pulse — founder SMS recipient
	founder_phone: Optional[str] = Field(default=None, env="FOUNDER_PHONE")  # E.164 format

	# Alerting
	alert_sms_number: Optional[str] = Field(default=None, env="ALERT_SMS_NUMBER")  # SMS target for match-rate alerts
	alert_sms_carrier: Optional[str] = Field(default=None, env="ALERT_SMS_CARRIER")  # e.g. tmomail.net, vtext.com

	# UptimeRobot (optional — used by scripts/setup_uptimerobot.py to create monitors)
	uptimerobot_api_key: Optional[SecretStr] = Field(default=None, env="UPTIMEROBOT_API_KEY")

	# Human close routing (Phase A)
	slack_human_close_webhook: Optional[str] = Field(default=None, env="SLACK_HUMAN_CLOSE_WEBHOOK")

	# Accelerated Wallet Push (fa016) — master kill switch.
	# Detector, sweep, Lifecycle graph, and API endpoints all skip when False.
	# Auto-flipped to False if Day-35 take_rate < wallet_adoption.floor_pct (12%).
	accelerated_wallet_push_enabled: bool = Field(default=False, env="ACCELERATED_WALLET_PUSH_ENABLED")

	# Freemium blurred-feed funnel (T-B3-01) — master launch toggle ANDed in
	# front of every funnel leg: free signup, blurred teaser/proof moment,
	# monetization wall, flash scarcity, abandonment nudges. Default True:
	# these flows are already live in prod; per-flow Lifecycle kill-switches
	# (first_payment_rate) still apply when this is ON.
	freemium_funnel_enabled: bool = Field(default=True, env="FREEMIUM_FUNNEL_ENABLED")

	# TCPA quiet-hours enforcement (8am–9pm recipient local time).
	# Set False in dev/staging to send SMS at any hour during testing.
	sms_quiet_hours_enabled: bool = Field(default=True, env="SMS_QUIET_HOURS_ENABLED")

	# Human review of Lifecycle outbound SMS. OFF by default — Lifecycle's messages send
	# immediately. This is only the *baseline*; operators flip the switch at
	# runtime via the admin queue (Redis override, see services/lifecycle_review_switch).
	# When ON, marketing sends are held as pending_review for manual approve/cancel.
	# Falls back to the pre-rename CORA_HUMAN_REVIEW_ENABLED name for one
	# release so existing prod overrides don't silently reset to the default
	# on deploy — drop the fallback once prod .env is confirmed migrated.
	lifecycle_human_review_enabled: bool = Field(
		default=False,
		validation_alias=AliasChoices("LIFECYCLE_HUMAN_REVIEW_ENABLED", "CORA_HUMAN_REVIEW_ENABLED"),
	)

	# NWS Weather / Storm Pack (fa018)
	# nws_weather_enabled      — master kill switch for entire NWS subsystem
	# nws_revenue_polling_enabled — controls whether poller triggers storm pack / Lifecycle
	# storm_pack_enabled        — controls bundle offer dispatch specifically
	# nws_lifecycle_urgency_enabled  — controls Lifecycle urgency graph dispatch specifically
	nws_weather_enabled: bool = Field(default=True, env="NWS_WEATHER_ENABLED")
	nws_revenue_polling_enabled: bool = Field(default=True, env="NWS_REVENUE_POLLING_ENABLED")
	storm_pack_enabled: bool = Field(default=True, env="STORM_PACK_ENABLED")
	# Falls back to the pre-rename NWS_CORA_URGENCY_ENABLED name for one release
	# — same rationale as lifecycle_human_review_enabled above.
	nws_lifecycle_urgency_enabled: bool = Field(
		default=True,
		validation_alias=AliasChoices("NWS_LIFECYCLE_URGENCY_ENABLED", "NWS_CORA_URGENCY_ENABLED"),
	)
	# Referenced by nws_webhook.process_alert steps 9+11 but missing until 2026-07 —
	# the AttributeError killed signal tagging + rescore on every alert (incidents
	# from weather stayed at 0 since fa018).
	storm_signal_tagging_enabled: bool = Field(default=True, env="STORM_SIGNAL_TAGGING_ENABLED")
	storm_signal_rescore_enabled: bool = Field(default=True, env="STORM_SIGNAL_RESCORE_ENABLED")
	nws_poll_interval_seconds: int = Field(default=300, env="NWS_POLL_INTERVAL_SECONDS")
	nws_supported_states: list = Field(default=["FL"], env="NWS_SUPPORTED_STATES")
	nws_relevant_events: list = Field(default=[
		"Tornado Warning", "Tornado Watch",
		"Severe Thunderstorm Warning", "Severe Thunderstorm Watch",
		"Hurricane Warning", "Hurricane Watch",
		"Tropical Storm Warning", "Tropical Storm Watch",
		"Flash Flood Warning", "Flood Warning",
		"High Wind Warning", "Wind Advisory",
		"Storm Surge Warning", "Storm Surge Watch",
		"Special Weather Statement",
	], env="NWS_RELEVANT_EVENTS")

	# Landing token secret (fa017) — HS256 key for signed missed-call /
	# email-onboarding links. Token carries (subscriber_id, source, exp) and
	# is validated by POST /api/landing/resolve-token. Falls back to
	# admin_jwt_secret when unset so local-dev works without extra env config.
	landing_token_secret: Optional[SecretStr] = Field(default=None, env="LANDING_TOKEN_SECRET")

	# WP-7 self-serve pre-fill — Backflip handoff adapter selection.
	# handoff_only (default) | fake | url | api. See src/services/backflip_port.py.
	backflip_adapter: str = Field(default="handoff_only", env="BACKFLIP_ADAPTER")
	backflip_prequal_url: Optional[str] = Field(default=None, env="BACKFLIP_PREQUAL_URL")

	# Synthflow outbound voice drops (Phase C)
	synthflow_api_base: str = Field(default="https://api.synthflow.ai/v2", env="SYNTHFLOW_API_BASE")
	synthflow_api_key: Optional[SecretStr] = Field(default=None, env="SYNTHFLOW_API_KEY")
	synthflow_outbound_agent_roofing: Optional[str] = Field(default=None, env="SYNTHFLOW_OUTBOUND_AGENT_ROOFING")
	synthflow_outbound_agent_remediation: Optional[str] = Field(default=None, env="SYNTHFLOW_OUTBOUND_AGENT_REMEDIATION")
	synthflow_outbound_agent_revenue_recovery: Optional[str] = Field(default=None, env="SYNTHFLOW_OUTBOUND_AGENT_REVENUE_RECOVERY")

	# Synthflow inbound signup flow (fa057)
	synthflow_inbound_agent: Optional[str] = Field(default=None, env="SYNTHFLOW_INBOUND_AGENT")
	synthflow_webhook_secret: Optional[SecretStr] = Field(default=None, env="SYNTHFLOW_WEBHOOK_SECRET")
	synthflow_inbound_did: Optional[str] = Field(default=None, env="SYNTHFLOW_INBOUND_DID")

	# QA-only: comma-separated E.164 team test numbers (incl. non-US). phone_utils.normalize lets them through
	# (US-only check), and lending texts to them skip the 8am-8pm borrower window (compliance.text_window_open,
	# logged as a WARNING; calls are never affected). Unset in production. Never a borrower's number; clear it and
	# restart the services right after a test.
	qa_test_phone_allowlist: Optional[str] = Field(default=None, env="QA_TEST_PHONE_ALLOWLIST")

	# Admin upload layer
	admin_username: str = Field(default="admin", env="ADMIN_USERNAME")
	admin_password: Optional[SecretStr] = Field(default=None, env="ADMIN_PASSWORD")
	admin_jwt_secret: Optional[SecretStr] = Field(default=None, env="ADMIN_JWT_SECRET")

	# Demo deal-room generator — standalone /demo/deal-room page, gated by a
	# shared passcode (not the admin JWT). Unset => the demo endpoint returns 503.
	demo_passcode: Optional[SecretStr] = Field(default=None, env="DEMO_PASSCODE")

	# Broker portal auth — separate secret so broker and admin tokens are independently
	# rotatable and cannot be cross-accepted. Required when broker portal is in use.
	broker_jwt_secret: Optional[SecretStr] = Field(default=None, env="BROKER_JWT_SECRET")

	# DB Backup — S3
	backup_s3_bucket: Optional[str] = Field(default=None, env="BACKUP_S3_BUCKET")
	backup_s3_prefix: str = Field(default="db-backups", env="BACKUP_S3_PREFIX")
	backup_s3_region: str = Field(default="us-east-1", env="BACKUP_S3_REGION")
	backup_aws_access_key_id: Optional[str] = Field(default=None, env="BACKUP_AWS_ACCESS_KEY_ID")
	backup_aws_secret_access_key: Optional[SecretStr] = Field(default=None, env="BACKUP_AWS_SECRET_ACCESS_KEY")
	backup_retention_daily: int = Field(default=7, env="BACKUP_RETENTION_DAILY")
	backup_retention_weekly: int = Field(default=4, env="BACKUP_RETENTION_WEEKLY")

	# Database Configuration
	database_url: str = Field(
		default="postgresql://user:password@localhost:5432/distressed_properties",
		env="DATABASE_URL",
		description="PostgreSQL connection string"
	)
	db_echo: bool = Field(
		default=False,
		env="DB_ECHO",
		description="Echo SQL queries for debugging"
	)
	db_pool_size: int = Field(
		default=5,
		env="DB_POOL_SIZE",
		description="Database connection pool size"
	)
	db_max_overflow: int = Field(
		default=10,
		env="DB_MAX_OVERFLOW",
		description="Max overflow connections beyond pool_size"
	)

	# Vera (Agent Lane) — read-only audit role connection
	vera_database_url: str = Field(
		default="",
		env="VERA_DATABASE_URL",
		description="Read-only Postgres DSN for the Vera audit agent (vera_readonly role). "
		"Empty until the role is provisioned via migrations/apply_vera_readonly_role.py."
	)
	vera_db_password: Optional[SecretStr] = Field(
		default=None,
		env="VERA_DB_PASSWORD",
		description="Password to set on the vera_readonly role. Only read by "
		"migrations/apply_vera_readonly_role.py at provisioning time; not used at runtime."
	)

	# County Launch Automation
	county_launch_source_county: str = Field(default="hillsborough", env="COUNTY_LAUNCH_SOURCE_COUNTY")
	county_launch_approvers: list = Field(default=[], env="COUNTY_LAUNCH_APPROVERS")
	county_launch_slack_channel: str = Field(default="", env="COUNTY_LAUNCH_SLACK_CHANNEL")
	county_launch_cooldown_hours: int = Field(default=24, env="COUNTY_LAUNCH_COOLDOWN_HOURS")
	county_launch_reminder_days: int = Field(default=7, env="COUNTY_LAUNCH_REMINDER_DAYS")
	slack_bot_token: Optional[SecretStr] = Field(default=None, env="SLACK_BOT_TOKEN")
	slack_signing_secret: Optional[SecretStr] = Field(default=None, env="SLACK_SIGNING_SECRET")
	slack_app_token: Optional[SecretStr] = Field(default=None, env="SLACK_APP_TOKEN")
	# Dedicated FA Max Slack app. It must not reuse the shared Slack app
	# credentials used by County Launch and other Relay ventures.
	fa_max_slack_bot_token: Optional[SecretStr] = Field(default=None, env="FA_MAX_SLACK_BOT_TOKEN")
	fa_max_slack_app_token: Optional[SecretStr] = Field(default=None, env="FA_MAX_SLACK_APP_TOKEN")
	fa_max_slack_signing_secret: Optional[SecretStr] = Field(default=None, env="FA_MAX_SLACK_SIGNING_SECRET")
	# Calendar scheduling. "fake" keeps every booking in memory; "live" writes
	# directly to Google Calendar; "ghl" writes to a GHL calendar instead,
	# relying on GHL's own two-way Google sync to reflect busy times — the
	# client's chosen setup (GHL calendar is master, synced to Google), so no
	# mode here reads Google directly once "ghl" is in use. None is the
	# default so a misconfigured environment cannot put a test meeting on the
	# client's real day.
	# Named LENDING_* (not FA_MAX_*): this toggle exists for the Next Deal
	# Lending booking flow specifically, same naming family as the
	# LENDING_GHL_* credentials it switches between.
	# FA_MAX_CALENDAR_MODE is the pre-WP-GL-5 name; drop the fallback once prod .env is migrated.
	lending_calendar_mode: str = Field(
		default="fake",
		validation_alias=AliasChoices("LENDING_CALENDAR_MODE", "FA_MAX_CALENDAR_MODE"),
	)
	fa_max_calendar_id: Optional[str] = Field(default=None, env="FA_MAX_CALENDAR_ID")
	# Domain-wide delegation impersonates a named user; this is whose calendar
	# bookings land on. Must be inside the Workspace the service account is
	# delegated within. Only read when lending_calendar_mode == "live".
	fa_max_calendar_subject: Optional[str] = Field(default=None, env="FA_MAX_CALENDAR_SUBJECT")
	# GHL calendar id bookings are written to when lending_calendar_mode ==
	# "ghl". Distinct from GHL_AP_PRO_CALENDAR_ID — that's an unrelated
	# calendar for a different venture. Named LENDING_GHL_* to match the
	# sub-account's other credentials below — it lives in Next Deal
	# Lending's GHL account, same naming family as the api key/location id
	# it's read alongside.
	lending_ghl_calendar_id: Optional[str] = Field(default=None, env="LENDING_GHL_CALENDAR_ID")
	# Next Deal Lending's own GHL sub-account — NOT GHL_API_KEY/
	# GHL_LOCATION_ID, which are Bay Street Capital's and already depended
	# on elsewhere (ghl_webhook.py's lead push). Shared with WP-GL-10
	# (confirmation/reminder texts) — same sub-account, same credentials,
	# same field names, so both features read one pair instead of each
	# minting its own.
	lending_ghl_api_key: Optional[SecretStr] = Field(default=None, env="LENDING_GHL_API_KEY")
	lending_ghl_location_id: Optional[str] = Field(default=None, env="LENDING_GHL_LOCATION_ID")
	# "Booked Calls" pipeline (WP-GL-5 scope: push bookings to Booked, gate
	# fails to Nurture — both stages live in this one pipeline, confirmed
	# directly against the real GHL account on 2026-10-05).
	lending_ghl_pipeline_id: Optional[str] = Field(default=None, env="LENDING_GHL_PIPELINE_ID")
	lending_ghl_stage_booked: Optional[str] = Field(default=None, env="LENDING_GHL_STAGE_BOOKED")
	lending_ghl_stage_nurture: Optional[str] = Field(default=None, env="LENDING_GHL_STAGE_NURTURE")
	# Fallback for the Command Center's self-message filter when Slack's
	# auth.test is unreachable at startup. Normally resolved dynamically.
	fa_max_slack_bot_user_id: Optional[str] = Field(default=None, env="FA_MAX_SLACK_BOT_USER_ID")
	# Sandbox Slack app used only for manual E2E verification of the Relay
	# approve/reject interactivity path against a real (non-production) Slack
	# workspace, so a tester can click real buttons without touching prod
	# channels or the prod FA Max signing secret. Accepted as an additional
	# fallback by _verify_slack_signature; never used to post/route anything.
	fa_max_test_slack_signing_secret: Optional[SecretStr] = Field(default=None, env="FA_MAX_TEST_SLACK_SIGNING_SECRET")
	vera_slack_channel: Optional[str] = Field(default=None, env="VERA_SLACK_CHANNEL")

	# Relay approval queue (RELAY-v2.2 sub-task R1). Non-FA-Max Relay ventures
	# reuse slack_bot_token / slack_signing_secret; FA Max uses its dedicated app.
	relay_slack_channel: str = Field(default="", env="RELAY_SLACK_CHANNEL")
	relay_approvers: list = Field(default=[], env="RELAY_APPROVERS")

	# THROUGH-v2.2 batch-approval layer. Reuses slack_bot_token/slack_signing_secret
	# above — no separate Slack app. Deliberately its own channel/approver list,
	# not relay_slack_channel/relay_approvers — a batch of N cold-outreach drafts
	# is a different review surface than Relay's per-item send approvals.
	cora_throughput_slack_channel: str = Field(default="", env="CORA_THROUGHPUT_SLACK_CHANNEL")
	cora_throughput_approvers: list = Field(default=[], env="CORA_THROUGHPUT_APPROVERS")
	cora_batch_expiry_hours: int = Field(default=72, env="CORA_BATCH_EXPIRY_HOURS", description="Hours before a pending Cora draft batch auto-expires. Override via env var.")

	# LEARN-v2.2 Layer 4 (Step 12) — lesson-hygiene sweep digest. Reuses
	# slack_bot_token above. Deliberately its own channel, not
	# county_launch_slack_channel — a lesson-hygiene digest is not a
	# county-launch approval and posting it there would surface in the wrong
	# review surface.
	learning_hygiene_slack_channel: str = Field(default="", env="LEARNING_HYGIENE_SLACK_CHANNEL")

	# WP-9 Dial List daily digest — the "MONEY" queue (FA MAX amendment 1).
	# Reuses slack_bot_token above; its own channel, not cora_throughput's
	# (cold-outreach draft approvals) nor relay's (per-item sends) — the dial
	# list is a read-only ranked calling aid, a distinct review surface.
	dial_list_slack_channel: str = Field(default="", env="DIAL_LIST_SLACK_CHANNEL")
	# The single operator (Josh) allowed to act on dial-list cards; a tap from
	# anyone else is ignored. Unset → no gate (dev/local only).
	dial_list_approver_user_id: str = Field(
		default="", env="DIAL_LIST_APPROVER_USER_ID"
	)
	# A dial-list source (deeds, permits, foreclosures, tax_deed_auction,
	# probate) whose last successful scraper run is older than this many days is
	# flagged "stale" in the digest header (failure-behavior visibility).
	dial_list_source_sla_days: int = Field(
		default=2, env="DIAL_LIST_SOURCE_SLA_DAYS"
	)

	# Relay email channel (RELAY-v2.2 sub-task R2). relay_instantly_campaign_id
	# is set once after running `python -m src.services.relay --setup-email-channel`
	# (see src/services/relay/channels_email.py) — unset means the email
	# channel is not yet provisioned.
	relay_instantly_campaign_id: Optional[str] = Field(default=None, env="RELAY_INSTANTLY_CAMPAIGN_ID")
	relay_instantly_sender_email: str = Field(
		default="noreply@forcedactionleads.com", env="RELAY_INSTANTLY_SENDER_EMAIL"
	)

	# Relay execution guards (RELAY-v2.2 sub-task R3). Send window is a
	# DELIVERABILITY control, not a legal one -- CAN-SPAM places no time
	# restriction on commercial email. 11:00-18:00 ET is inside 08:00-18:00
	# local for every continental US timezone, so Relay needs no per-recipient
	# timezone data. Set start=0/end=24 to disable.
	relay_send_window_start: int = Field(default=11, env="RELAY_SEND_WINDOW_START")
	relay_send_window_end: int = Field(default=18, env="RELAY_SEND_WINDOW_END")
	relay_send_window_timezone: str = Field(default="America/New_York", env="RELAY_SEND_WINDOW_TIMEZONE")
	# Per-channel sends per calendar day (build spec §9.1: "Gmail 20/day").
	relay_daily_ceiling: int = Field(default=20, env="RELAY_DAILY_CEILING")

	# Lifecycle self-healing (fa034). Default OFF — must be opted in per environment.
	# When false, src/tasks/lifecycle_self_healing.py is a no-op (returns 0 without
	# touching DB/Redis). Rollout: ship code → enable in dev → soak in staging
	# → enable in prod after a quiet week.
	# Falls back to the pre-rename CORA_SELF_HEALING_ENABLED name for one
	# release — same rationale as lifecycle_human_review_enabled above.
	lifecycle_self_healing_enabled: bool = Field(
		default=False,
		validation_alias=AliasChoices("LIFECYCLE_SELF_HEALING_ENABLED", "CORA_SELF_HEALING_ENABLED"),
	)
	# Slack channel for Lifecycle incident posts. When unset, post_incident_slack()
	# falls back to email.send_alert (same path as heartbeat_monitor /
	# anomaly_pager). Slack-disabled is NEVER a silent failure.
	lifecycle_incident_slack_channel: Optional[str] = Field(default=None, env="LIFECYCLE_INCIDENT_SLACK_CHANNEL")

	# QUALITY-v2.2 Q3 — handoff-contract auto-reject notifications (decision D2:
	# "auto-reject triggers a Slack message to Josh"). Reuses slack_bot_token
	# above, same convention as relay_slack_channel/lifecycle_incident_slack_channel.
	quality_contracts_slack_channel: Optional[str] = Field(default=None, env="QUALITY_CONTRACTS_SLACK_CHANNEL")

	# Forced Action MAX — WP-6 Repeat & Maturity Engine. Alert channel for
	# borrower relationship touchpoints (loan maturity, next project, DSCR, expansion).
	relationships_slack_channel: Optional[str] = Field(default=None, env="RELATIONSHIPS_SLACK_CHANNEL")

	# Stage 10 — Prometheus metrics exposition (fa055).
	# When true, GET /metrics returns Prometheus text format with kill-switch
	# business metrics and variant slot performance.
	prometheus_enabled: bool = Field(default=False, env="PROMETHEUS_ENABLED")
	# Shared secret for Alertmanager → /webhooks/alerts/prometheus.
	# When unset the endpoint is open (acceptable for internal-only deploys).
	prometheus_alert_webhook_secret: Optional[str] = Field(
		default=None, env="PROMETHEUS_ALERT_WEBHOOK_SECRET"
	)

	# ── Stage 12 — White-label Tier (fa056) ─────────────────────────────────
	# Separate JWT secret from admin_jwt_secret so WL and admin auth are
	# independently rotatable. Falls back to admin_jwt_secret when unset (dev).
	wl_jwt_secret: Optional[SecretStr] = Field(default=None, env="WL_JWT_SECRET")
	# Stripe price IDs for $2,500/mo and $5,000/mo WL plans (live + test).
	# Read via active_stripe_price("wl_standard" / "wl_premium") so STRIPE_TEST_MODE
	# selects the right one automatically.
	stripe_price_wl_standard: Optional[str] = Field(default=None, env="STRIPE_PRICE_WL_STANDARD")
	stripe_price_wl_premium: Optional[str] = Field(default=None, env="STRIPE_PRICE_WL_PREMIUM")
	stripe_test_price_wl_standard: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WL_STANDARD")
	stripe_test_price_wl_premium: Optional[str] = Field(default=None, env="STRIPE_TEST_PRICE_WL_PREMIUM")
	# Public base URL of the React frontend — used to build links in WL emails
	# (verify-email, password reset, invites, login). Dev default points at the
	# Vite dev server; set WL_FRONTEND_BASE_URL=https://app.forcedactionleads.com in prod.
	wl_frontend_base_url: str = Field(default="http://localhost:5173", env="WL_FRONTEND_BASE_URL")
	# Separate webhook secret for the /webhooks/stripe/white-label endpoint
	wl_stripe_webhook_secret: Optional[SecretStr] = Field(default=None, env="WL_STRIPE_WEBHOOK_SECRET")
	# Trial duration; set to 0 to disable trials
	wl_trial_period_days: int = Field(default=14, env="WL_TRIAL_PERIOD_DAYS")
	# Default daily API request cap per WL client (overridable per client in DB)
	wl_api_requests_per_day: int = Field(default=10000, env="WL_API_REQUESTS_PER_DAY")
	# Directory for WL client logo uploads (relative to repo root)
	wl_logo_upload_dir: str = Field(default="reports/white_label_logos", env="WL_LOGO_UPLOAD_DIR")
	# Comma-separated extra CORS origins for white-label client frontends.
	# wl_frontend_base_url is always included; add client-hosted app domains here.
	wl_allowed_origins: str = Field(default="", env="WL_ALLOWED_ORIGINS")
	# Clay enrichment API key (for /api/wl/data/contractors)
	clay_api_key: Optional[SecretStr] = Field(default=None, env="CLAY_API_KEY")
	clay_api_base: str = Field(default="https://api.clay.com/v1", env="CLAY_API_BASE")
	# Days before cached Clay enrichment data is considered stale
	clay_enrichment_ttl_days: int = Field(default=7, env="CLAY_ENRICHMENT_TTL_DAYS")
	# Shared bearer secret Clay must send when calling our HTTP API enrichment
	# endpoints (e.g. POST /api/clay/resolve-linkedin-url). Header:
	#   Authorization: Bearer <CLAY_HTTP_API_SECRET>
	# When unset, those endpoints return 503 (refuse to run unauthenticated).
	clay_http_api_secret: Optional[SecretStr] = Field(default=None, env="CLAY_HTTP_API_SECRET")

	# ── 3M Deal-Room ROI config ─────────────────────────────────────────────
	# Cost of a single shared Angi lead — shown in the per-tier ROI comparison.
	# Editable without code deploy.
	angi_shared_lead_cost: int = Field(default=65, env="ANGI_SHARED_LEAD_COST")

	# ── Subscriber feed auth (fa061) ────────────────────────────────────────
	# JWT secret for subscriber feed login. Separate from admin/WL so it's
	# independently rotatable; falls back to admin_jwt_secret when unset (dev).
	subscriber_jwt_secret: Optional[SecretStr] = Field(default=None, env="SUBSCRIBER_JWT_SECRET")

	# ── Aircall (Closer Cockpit, S1b) ───────────────────────────────────────
	# Basic-auth pair for the Aircall REST API (api_id:api_token) and the
	# signing token used to verify inbound webhook events. All optional so the
	# app boots without Aircall configured (feature-gated).
	aircall_api_id: Optional[SecretStr] = Field(default=None, env="AIRCALL_API_ID")
	aircall_api_token: Optional[SecretStr] = Field(default=None, env="AIRCALL_API_TOKEN")
	batchdialer_api_key: Optional[SecretStr] = Field(default=None, env="BATCHDIALER_API_KEY")
	missed_call_text_enabled: bool = Field(default=False, env="MISSED_CALL_TEXT_ENABLED")  # WP-GL-9; off until consent + sender confirmed
	lending_transcript_ingest_enabled: bool = Field(default=False, env="LENDING_TRANSCRIPT_INGEST_ENABLED")  # T-12; off: each extraction is a Claude call
	# Josh's booking link in the missed-call texts (launch runbook Line 9). Off until the 10DLC campaign declares
	# embedded links and the client approves the added line; off = the approved wording, no link.
	lending_text_back_booking_link_enabled: bool = Field(default=False, env="LENDING_TEXT_BACK_BOOKING_LINK_ENABLED")
	# Backflip borrower conflict check on the lending load. Off for launch: there is no
	# Backflip export, and a missing or stale feed blocks every record when it is on.
	lending_backflip_check_enabled: bool = Field(default=False, env="LENDING_BACKFLIP_CHECK_ENABLED")
	# Instant quote endpoint (POST /api/lending/instant-quote on lending-api). Off until the client's go;
	# callers send the key in X-Api-Key. Unset key = every caller refused.
	lending_instant_quote_enabled: bool = Field(default=False, env="LENDING_INSTANT_QUOTE_ENABLED")
	lending_instant_quote_api_key: Optional[SecretStr] = Field(default=None, env="LENDING_INSTANT_QUOTE_API_KEY")
	# R1 0.1: token for the loan-file stage endpoint (POST /api/lending/loan-files/{id}/stage on lending-api),
	# sent in X-Admin-Token. Unset = the endpoint refuses every caller.
	lending_admin_token: Optional[SecretStr] = Field(default=None, env="LENDING_ADMIN_TOKEN")
	# Second program's 1-exit new-construction rule. Off until the client approves that program in writing.
	lending_instant_quote_exit_rule_enabled: bool = Field(default=False, env="LENDING_INSTANT_QUOTE_EXIT_RULE_ENABLED")
	# T-07 Minute-5 pre-qualification PDF. Off until Josh + compliance review the template.
	lending_prequal_pdf_enabled: bool = Field(default=False, env="LENDING_PREQUAL_PDF_ENABLED")
	# Placeholder range: +/- this percent around the requested amount, clamped to fitting lenders' limits.
	lending_prequal_range_pct: int = Field(default=10, env="LENDING_PREQUAL_RANGE_PCT")
	# Sender of the pre-qual email. Set a verified Next Deal Lending mailbox before enabling; unset = GHL's shared address.
	lending_prequal_email_from: Optional[str] = Field(default=None, env="LENDING_PREQUAL_EMAIL_FROM")
	# P-1 Partner Door. The form will not open until Josh's consent wording is set here (shown verbatim, stored on each file).
	lending_partner_consent_text: str = Field(default="", env="LENDING_PARTNER_CONSENT_TEXT")
	lending_partner_upload_dir: str = Field(default="data/partner_uploads", env="LENDING_PARTNER_UPLOAD_DIR")  # uploads + generated pre-qual PDFs
	lending_partner_link_base_url: str = Field(default="", env="LENDING_PARTNER_LINK_BASE_URL")  # public host of partner links, e.g. https://api.nextdeallending.com; unset = /partners creates no links
	# R1 1.8 staged intake (/api/lending/apply on lending-api). Off = the pages and the partner "send to buyer" form are not served.
	lending_staged_intake_enabled: bool = Field(default=False, env="LENDING_STAGED_INTAKE_ENABLED")
	lending_intake_upload_dir: str = Field(default="data/intake_uploads", env="LENDING_INTAKE_UPLOAD_DIR")  # purchase contracts
	lending_intake_link_base_url: str = Field(default="", env="LENDING_INTAKE_LINK_BASE_URL")  # public host of resume / buyer links (https); unset = the request's own host
	lending_intake_channel: str = Field(default="", env="LENDING_INTAKE_CHANNEL")  # Slack channel for "Sunbiz standing attached" notes; unset = not posted
	lending_parcel_lookup_enabled: bool = Field(default=False, env="LENDING_PARCEL_LOOKUP_ENABLED")  # ATTOM parcel facts (paid after the trial)
	attom_api_key: SecretStr = Field(default=SecretStr(""), env="ATTOM_API_KEY")
	lending_expected_database: str = Field(default="", env="LENDING_EXPECTED_DATABASE")  # staging guard: lending-api refuses to start unless DATABASE_URL names this database
	# R1 1.3 morning list ("Today's list" in Cora's morning digest, src/lending/morning_list/); off = digest unchanged.
	lending_morning_digest_time: str = Field(default="07:47", env="LENDING_MORNING_DIGEST_TIME")  # ET HH:MM; posts until noon
	lending_morning_list_enabled: bool = Field(default=False, env="LENDING_MORNING_LIST_ENABLED")
	lending_morning_drafts_enabled: bool = Field(default=False, env="LENDING_MORNING_DRAFTS_ENABLED")  # approval cards only, never auto-sent
	lending_morning_list_size: int = Field(default=50, env="LENDING_MORNING_LIST_SIZE")
	lending_morning_list_lead_days: int = Field(default=14, env="LENDING_MORNING_LIST_LEAD_DAYS")
	lending_fee_ranking_enabled: bool = Field(default=False, env="LENDING_FEE_RANKING_ENABLED")  # R1 1.3 G2c: list shown by expected fee per Josh hour (labelled estimates); off = tier order
	# R1 1.3: money-model inputs as JSON over the defaults in config/lending_money_model.py (points, close_rates, josh_hours); a bare number = client-confirmed; empty = defaults. No code release to change.
	lending_money_model_json: str = Field(default="", env="LENDING_MONEY_MODEL_JSON")
	lending_david_slack_user_id: str = Field(default="", env="LENDING_DAVID_SLACK_USER_ID")  # @-mentioned on David's block
	# R1 1.3 Clay gap lookups (FA workspace routines; key CLAY_API_KEY). Cap 0 = no lookups until the client sets a budget.
	lending_clay_api_base: str = Field(default="https://api.clay.com/public/v0", env="LENDING_CLAY_API_BASE")
	lending_clay_email_enabled: bool = Field(default=False, env="LENDING_CLAY_EMAIL_ENABLED")
	lending_clay_llc_enabled: bool = Field(default=False, env="LENDING_CLAY_LLC_ENABLED")  # 0/12 live matches 2026-11-25
	lending_clay_email_routine: str = Field(default="", env="LENDING_CLAY_EMAIL_ROUTINE")  # e.g. workflow:wf_...
	lending_clay_llc_routine: str = Field(default="", env="LENDING_CLAY_LLC_ROUTINE")
	lending_clay_daily_cap: int = Field(default=0, env="LENDING_CLAY_DAILY_CAP")
	lending_clay_ttl_days: int = Field(default=30, env="LENDING_CLAY_TTL_DAYS")
	# P2.4 closing blocker card (7 AM, LENDING_CORA_CHANNEL) and document chase (src/lending/closing/); both off by default.
	lending_closing_blockers_enabled: bool = Field(default=False, env="LENDING_CLOSING_BLOCKERS_ENABLED")
	lending_doc_chase_enabled: bool = Field(default=False, env="LENDING_DOC_CHASE_ENABLED")
	# Morning screening of declined / unassigned files for secondary lender packages. The packet validator's
	# upload-time scan does not depend on this flag.
	lending_secondary_screen_enabled: bool = Field(default=False, env="LENDING_SECONDARY_SCREEN_ENABLED")
	# Days after which a pricing sheet / bank statement is too old for a lender package.
	lending_pricing_sheet_max_age_days: int = Field(default=30, env="LENDING_PRICING_SHEET_MAX_AGE_DAYS")
	lending_bank_statement_max_age_days: int = Field(default=60, env="LENDING_BANK_STATEMENT_MAX_AGE_DAYS")
	# R1 1.7 gap fix (client answer Q2/Q5-Q8): draft "fit not confirmed" packages (a lender fits once a missing fact
	# is known). False = clear fits only, and open unsubmitted possible-fit drafts are retired by the next screen.
	lending_secondary_draft_possible: bool = Field(default=True, env="LENDING_SECONDARY_DRAFT_POSSIBLE")
	# JSON {"<lender_key>": [{"code": "...", "label": "..."}]} replacing that lender's document checklist
	# (config/lending_closing.LENDER_CHECKLISTS); empty = the code lists; bad JSON = the code lists + a warning.
	lending_lender_checklists_json: str = Field(default="", env="LENDING_LENDER_CHECKLISTS_JSON")
	# Chase texts carry the upload link. Off until the 10DLC campaign declares embedded links (the same condition as
	# LENDING_TEXT_BACK_BOOKING_LINK_ENABLED); off = the request and reminders go by email, or to Cora's inbox as
	# "call them" when there is no email.
	lending_doc_chase_sms_links_enabled: bool = Field(default=False, env="LENDING_DOC_CHASE_SMS_LINKS_ENABLED")
	# Borrower documents (link host = LENDING_PARTNER_LINK_BASE_URL). An absolute path on persistent, backed-up
	# storage; unset or relative = no chase starts and no upload is stored (a rebuild could lose them).
	lending_doc_upload_dir: str = Field(default="", env="LENDING_DOC_UPLOAD_DIR")
	# Josh's restricted Drive folder for borrower documents (only Josh, plus the lending service account as Content
	# manager; never a team-wide folder). Empty = documents stay on the server only.
	lending_doc_upload_drive_folder_id: str = Field(default="", env="LENDING_DOC_UPLOAD_DRIVE_FOLDER_ID")
	# Shared secret the GHL "DND changed" workflow sends in X-Webhook-Secret. Unset = endpoint closed.
	lending_ghl_webhook_secret: Optional[SecretStr] = Field(default=None, env="LENDING_GHL_WEBHOOK_SECRET")
	lending_ghl_sms_from_number: Optional[str] = Field(default=None, env="LENDING_GHL_SMS_FROM_NUMBER")  # E.164; the GHL SMS number (texting only). Calls run through BatchDialer on a different number
	# lending_ghl_api_key / lending_ghl_location_id are defined once, above,
	# alongside the rest of the LENDING_GHL_* credential group.
	# WP-GL-11 website lead form. A stage in the "Booked Calls" pipeline (LENDING_GHL_PIPELINE_ID, above) for new web inquiries. With
	# either unset the lead is saved to the contact only (no pipeline card): the pipeline has no
	# new-lead stage until Josh decides one. Optional GHL custom field ids for the ticked consent values.
	lending_ghl_stage_new_lead: Optional[str] = Field(default=None, env="LENDING_GHL_STAGE_NEW_LEAD")
	lending_ghl_cf_sms_consent: Optional[str] = Field(default=None, env="LENDING_GHL_CF_SMS_CONSENT")
	lending_ghl_cf_deal_drop_optin: Optional[str] = Field(default=None, env="LENDING_GHL_CF_DEAL_DROP_OPTIN")
	# Optional GHL custom field ids for the call-only box and the form's loan amount / credit band. Unset = not written to
	# the contact; the values stay in lending.web_leads and in the contact note. The property address and state are note-only:
	# the contact's own address fields are not the property's.
	lending_ghl_cf_call_consent: Optional[str] = Field(default=None, env="LENDING_GHL_CF_CALL_CONSENT")
	lending_ghl_cf_loan_amount: Optional[str] = Field(default=None, env="LENDING_GHL_CF_LOAN_AMOUNT")
	lending_ghl_cf_credit_band: Optional[str] = Field(default=None, env="LENDING_GHL_CF_CREDIT_BAND")
	# Chunk 1 Addendum 1.2.2: the form's property address, written only when given. Comma-separated Booked Calls stage ids a
	# returning web contact's card is moved out of, back to the new-lead stage (Nurture/Lost); empty = Nurture only.
	lending_ghl_cf_property_address: Optional[str] = Field(default=None, env="LENDING_GHL_CF_PROPERTY_ADDRESS")
	lending_ghl_reopen_stage_ids: str = Field(default="", env="LENDING_GHL_REOPEN_STAGE_IDS")
	# T-11 LendingFlow intake. Off by default; the receiver is closed (503) until the flag is on AND the secret is set.
	lending_lendingflow_enabled: bool = Field(default=False, env="LENDING_LENDINGFLOW_ENABLED")
	lending_lendingflow_webhook_secret: Optional[SecretStr] = Field(default=None, env="LENDING_LENDINGFLOW_WEBHOOK_SECRET")
	# R1 0.5 D6: optional HMAC-SHA256 (hex) of the raw LendingFlow body in this header; checked only while the key is set
	lending_lendingflow_hmac_secret: Optional[SecretStr] = Field(default=None, env="LENDING_LENDINGFLOW_HMAC_SECRET")
	lending_lendingflow_hmac_header: str = Field(default="X-LendingFlow-Signature", env="LENDING_LENDINGFLOW_HMAC_HEADER")
	# Pipeline stage (in LENDING_GHL_PIPELINE_ID) for new LendingFlow leads; unset = contact only.
	lending_ghl_stage_lendingflow_new: Optional[str] = Field(default=None, env="LENDING_GHL_STAGE_LENDINGFLOW_NEW")
	# LendingFlow -> BatchDialer campaign "LendingFlow" (src/lending/lendingflow_dialer.py). Off: nothing is loaded; leads
	# already loaded are still removed once they are handled in GHL. Delay before a new lead is loaded: 0 = on the next sweep
	# (no head start for GHL; a GHL booking or connected call still removes the lead). Set minutes to give GHL a head start.
	lending_lendingflow_dialer_enabled: bool = Field(default=False, env="LENDING_LENDINGFLOW_DIALER_ENABLED")
	# Website leads into the BatchDialer campaign "Website" (same dialer step; call-consent tick + DNC scrub required).
	lending_web_lead_dialer_enabled: bool = Field(default=False, env="LENDING_WEB_LEAD_DIALER_ENABLED")
	lending_lendingflow_dialer_delay_minutes: int = Field(default=0, env="LENDING_LENDINGFLOW_DIALER_DELAY_MINUTES")
	# BatchDialer call results as tags + a "last BatchDialer call" field on the GHL contact (src/lending/bd_result_to_ghl.py).
	lending_bd_result_to_ghl_enabled: bool = Field(default=False, env="LENDING_BD_RESULT_TO_GHL_ENABLED")
	lending_ghl_cf_last_bd_call: Optional[str] = Field(default=None, env="LENDING_GHL_CF_LAST_BD_CALL")  # GHL custom field id; unset = tags only
	# GHL dropdown custom field "Last BatchDialer result" (options = the 10 result codes); unset = not written
	lending_ghl_cf_last_bd_result: Optional[str] = Field(default=None, env="LENDING_GHL_CF_LAST_BD_RESULT")
	# GHL call results on the BatchDialer contact card (custom field card_ghl_call; src/lending/ghl_result_to_bd.py).
	lending_ghl_result_to_bd_enabled: bool = Field(default=False, env="LENDING_GHL_RESULT_TO_BD_ENABLED")
	# T-09 intro SMS. Off: the tag that starts the GHL intro workflow is never added, so nobody is texted. Turn on only after
	# Josh confirms LendingFlow's consent and DNC check. Needs the id of the GHL contact custom field "intro_name".
	lending_intro_sms_enabled: bool = Field(default=False, env="LENDING_INTRO_SMS_ENABLED")
	# P2.1 Speed-to-Lead call cascade (src/lending/speed_to_lead.py). Off: the tag that starts the GHL "NDL - Speed to
	# Lead" workflow (Josh -> David -> Voice AI at 2 min) is never added, so nobody is called by it.
	lending_speed_to_lead_enabled: bool = Field(default=False, env="LENDING_SPEED_TO_LEAD_ENABLED")
	# After-hours voicemail / answering-service intake (POST /webhooks/lending/after-hours-intake); closed (503) while off
	lending_after_hours_intake_enabled: bool = Field(default=False, env="LENDING_AFTER_HOURS_INTAKE_ENABLED")
	# Night responder: an after-hours inquiry opens a three-question conversation and inbound replies advance it. Off: no conversation is opened or advanced
	lending_after_hours_conversation_enabled: bool = Field(default=False, env="LENDING_AFTER_HOURS_CONVERSATION_ENABLED")
	# GHL calendar (Next Deal Lending account) the night responder offers morning call slots from and books on. Unset: no slots are offered
	lending_after_hours_calendar_id: Optional[str] = Field(default=None, env="LENDING_AFTER_HOURS_CALENDAR_ID")
	# Carrier (10DLC) approval for lending texts Cora sends after Approve; until true an approved text waits (then blocks at expiry)
	lending_sms_carrier_approved: bool = Field(default=False, env="LENDING_SMS_CARRIER_APPROVED")
	# R1 0.11 SMS line-type gate: a lending phone with no stored line type is looked up with Telnyx (TELNYX_API_KEY),
	# at most this many lookups per ET day; off, or over the cap, the number is not texted.
	line_type_telnyx_fallback_enabled: bool = Field(default=True, env="LINE_TYPE_TELNYX_FALLBACK_ENABLED")
	line_type_max_lookups_per_day: int = Field(default=200, env="LINE_TYPE_MAX_LOOKUPS_PER_DAY")
	# R1 0.4: per-minute send caps per channel (10DLC throughput for SMS), shared by every sender on that channel; approval cards keep 10 slots free for live replies
	lending_sms_per_minute: int = Field(default=60, ge=1, env="LENDING_SMS_PER_MINUTE")
	lending_email_per_minute: int = Field(default=30, ge=1, env="LENDING_EMAIL_PER_MINUTE")
	lending_instantly_per_minute: int = Field(default=30, ge=1, env="LENDING_INSTANTLY_PER_MINUTE")
	# R1 0.6: pause automated outbound while an opt-out feed is past its freshness limit (config/lending_fallbacks.py). Off: the watch only posts "would have paused"
	lending_failclosed_pause_enabled: bool = Field(default=False, env="LENDING_FAILCLOSED_PAUSE_ENABLED")
	lending_ghl_cf_intro_name: Optional[str] = Field(default=None, env="LENDING_GHL_CF_INTRO_NAME")
	# GHL contact custom field "lead_id": every LendingFlow push writes our lendingflow_leads.lead_uuid; unset = not written
	lending_ghl_cf_lead_id: Optional[str] = Field(default=None, env="LENDING_GHL_CF_LEAD_ID")
	# T-12 background enrichment card + routing. Off: no card is built, the deal-facts webhook returns 503.
	lending_enrichment_enabled: bool = Field(default=False, env="LENDING_ENRICHMENT_ENABLED")
	# Street View Static API (metadata lookup only; the key is never put in a posted link). Unset = no Street View.
	google_maps_api_key: Optional[SecretStr] = Field(default=None, env="GOOGLE_MAPS_API_KEY")
	aircall_webhook_token: Optional[SecretStr] = Field(default=None, env="AIRCALL_WEBHOOK_TOKEN")

	# ── Lending engine: call disposition logging ──
	# Slack bot and Sheet, separate from the FA settings above.
	# All optional so the app boots without lending configured. Uses DATABASE_URL.
	lending_dialer_campaign_ids: str = Field(default="", env="LENDING_DIALER_CAMPAIGN_IDS")  # comma-separated; empty ignores every event
	lending_seat_groups: str = Field(default="", env="LENDING_SEAT_GROUPS")  # "agentid:A,agentid:B" (BatchDialer agent id) -> shift group per seat
	lending_disposition_missing_alert_minutes: int = Field(default=10, env="LENDING_DISPOSITION_MISSING_ALERT_MINUTES")
	lending_slack_bot_token: Optional[SecretStr] = Field(default=None, env="LENDING_SLACK_BOT_TOKEN")
	lending_slack_test_enabled: bool = Field(default=False, env="LENDING_SLACK_TEST_ENABLED")  # true while testing: posts about test records (config/lending_test_data.py rules) go to Slack; false (live) skips them
	lending_test_ips: str = Field(default="", env="LENDING_TEST_IPS")  # comma-separated office IPs: website leads submitted from them are test leads (is_test, kept out of Slack on live)
	lending_dial_tasks_channel: str = Field(default="", env="LENDING_DIAL_TASKS_CHANNEL")  # #dial-tasks channel ID
	lending_dnc_alert_channel: str = Field(default="", env="LENDING_DNC_ALERT_CHANNEL")  # DNC not propagated / removal pending; channel ID, unset = not posted
	lending_replies_channel: str = Field(default="", env="LENDING_REPLIES_CHANNEL")  # #lead-alerts: rate/terms and reschedule handoffs, AI-quote alerts, reply SLA; channel ID, Cora's bot must be a member
	lending_unified_inbox_enabled: bool = Field(default=False, env="LENDING_UNIFIED_INBOX_ENABLED")  # R1 1.5: GHL texts/emails and missed inbound calls into one triage stream; docs/lending/unified-inbox.md
	lending_daily_channel: str = Field(default="", env="LENDING_DAILY_CHANNEL")  # #lending-daily: 7:20pm and hourly scoreboards; channel ID
	lending_partner_channel: str = Field(default="", env="LENDING_PARTNER_CHANNEL")  # #deals: P-1 partner file cards; Cora's bot must be a member; unset = no card
	# T-10 uncalled-lead alarms (src/lending/uncalled_alarm_worker.py)
	lending_uncalled_alarms_enabled: bool = Field(default=False, env="LENDING_UNCALLED_ALARMS_ENABLED")
	lending_ghl_app_url: str = Field(default="https://app.gohighlevel.com", env="LENDING_GHL_APP_URL")  # GHL web app base for contact links (white-label domain if any)
	lending_lead_arrival_alert_enabled: bool = Field(default=False, env="LENDING_LEAD_ARRIVAL_ALERT_ENABLED")  # T-05: @-mention Josh in LENDING_OPS_CHANNEL when a LendingFlow lead arrives
	lending_alarm_sms_to: Optional[str] = Field(default=None, env="LENDING_ALARM_SMS_TO")  # Josh's mobile; normalized before use
	# External watchdog (src/lending/watchdog/daemon.py, systemd ndl-watchdog; docs/lending/watchdog.md)
	lending_watchdog_enabled: bool = Field(default=False, env="LENDING_WATCHDOG_ENABLED")
	lending_watchdog_backup_sms_to: Optional[str] = Field(default=None, env="LENDING_WATCHDOG_BACKUP_SMS_TO")  # second recipient; normalized before use
	lending_watchdog_telnyx_from_number: Optional[str] = Field(default=None, env="LENDING_WATCHDOG_TELNYX_FROM_NUMBER")  # the alerts-only number; unset = no Telnyx fallback
	lending_watchdog_telnyx_messaging_profile_id: Optional[str] = Field(default=None, env="LENDING_WATCHDOG_TELNYX_MESSAGING_PROFILE_ID")  # falls back to TELNYX_MESSAGING_PROFILE_ID
	lending_watchdog_public_base_url: str = Field(default="", env="LENDING_WATCHDOG_PUBLIC_BASE_URL")  # https://<lending domain>; unset = door checks off
	lending_watchdog_poll_seconds: int = Field(default=120, env="LENDING_WATCHDOG_POLL_SECONDS")
	lending_watchdog_fail_polls: int = Field(default=2, env="LENDING_WATCHDOG_FAIL_POLLS")
	lending_watchdog_repeat_minutes: int = Field(default=120, env="LENDING_WATCHDOG_REPEAT_MINUTES")
	lending_watchdog_ghl_window_minutes: int = Field(default=240, env="LENDING_WATCHDOG_GHL_WINDOW_MINUTES")
	lending_watchdog_ghl_min_calls: int = Field(default=5, env="LENDING_WATCHDOG_GHL_MIN_CALLS")  # 0 = GHL cross-check off
	lending_watchdog_card_age_minutes: int = Field(default=120, env="LENDING_WATCHDOG_CARD_AGE_MINUTES")
	lending_watchdog_reply_backlog: int = Field(default=3, env="LENDING_WATCHDOG_REPLY_BACKLOG")
	lending_watchdog_open_failures: int = Field(default=5, env="LENDING_WATCHDOG_OPEN_FAILURES")
	lending_watchdog_units: str = Field(
		default="lending-api,fa-lending-cora,fa-lending-cdr-poller,fa-lending-uncalled-alarm-worker,"
		"fa-lending-reminder-worker,fa-lending-transcript-worker,fa-lending-opt-out-poller,fa-lending-dialer-sweep",
		env="LENDING_WATCHDOG_UNITS")  # comma-separated systemd units; empty = unit check off
	lending_watchdog_doors: str = Field(
		default="ghl-stage,ghl-disposition,lendingflow,instantly,website", env="LENDING_WATCHDOG_DOORS")  # comma-separated door names (config/lending_watchdog.py); remove a connector that is off on purpose
	lending_watchdog_health_url: str = Field(default="http://127.0.0.1:8010/health", env="LENDING_WATCHDOG_HEALTH_URL")
	lending_watchdog_state_path: str = Field(default="/var/lib/ndl-watchdog/state.json", env="LENDING_WATCHDOG_STATE_PATH")
	# Uncalled-lead alarm working hours, Eastern, HH:MM 24h, Mon-Fri. No alarm or retry outside them; those leads go
	# on the 08:55 "call these first" list. Start inclusive, end exclusive.
	lending_alarm_hours_start: str = Field(default="09:00", env="LENDING_ALARM_HOURS_START")
	lending_alarm_hours_end: str = Field(default="19:15", env="LENDING_ALARM_HOURS_END")
	# Dialer calling window, HH:MM 24h, start inclusive, end exclusive. A dial needs BOTH windows open.
	# LOCAL = the borrower's own timezone (legal floor 08:00-20:00, config.lending_compliance.CALL_WINDOW_START/_END).
	# ET = Josh's hours, Eastern. Values can only NARROW calling: compliance.dial_window() clamps both windows to
	# the legal 08:00-20:00 floor (P0.1) and logs an ERROR when a configured value is wider.
	# Texts keep the fixed 08:00-20:00 local window and are not affected by these.
	lending_call_window_local_start: str = Field(default="08:00", env="LENDING_CALL_WINDOW_LOCAL_START")
	lending_call_window_local_end: str = Field(default="20:00", env="LENDING_CALL_WINDOW_LOCAL_END")
	lending_call_window_et_start: str = Field(default="09:00", env="LENDING_CALL_WINDOW_ET_START")
	lending_call_window_et_end: str = Field(default="19:15", env="LENDING_CALL_WINDOW_ET_END")
	lending_ops_channel: str = Field(default="", env="LENDING_OPS_CHANNEL")  # #lead-alerts channel ID: call-now alert, 5-minute flags, returning-borrower alert
	lending_ops_notice_channel: str = Field(default="", env="LENDING_OPS_NOTICE_CHANNEL")  # opt-out mailbox and webhook-failure alerts; channel ID, unset = not posted
	# P1.3 Instantly replies (src/lending/instantly_replies.py): NDL's own Instantly workspace, separate from FA's
	# INSTANTLY_* settings. POST /webhooks/lending/instantly is closed (503) while the secret is unset; approved answers
	# go back in the Instantly thread only when the API key is set.
	lending_instantly_webhook_secret: Optional[SecretStr] = Field(default=None, env="LENDING_INSTANTLY_WEBHOOK_SECRET")
	lending_instantly_api_key: Optional[SecretStr] = Field(default=None, env="LENDING_INSTANTLY_API_KEY")
	lending_instantly_base_url: str = Field(default="https://api.instantly.ai", env="LENDING_INSTANTLY_BASE_URL")
	# 14-day follow-up (src/lending/ghl_call_import.py): record calls made in GoHighLevel in lending.call_dispositions
	lending_ghl_call_import_enabled: bool = Field(default=False, env="LENDING_GHL_CALL_IMPORT_ENABLED")
	# R1 1.6 G2: the import also stores every outbound GHL call by LENDING_DAVID_GHL_USER_ID, any lead type (needs the switch above)
	lending_ghl_call_import_david_enabled: bool = Field(default=False, env="LENDING_GHL_CALL_IMPORT_DAVID_ENABLED")
	# R1 1.1 contact spine sync (src/tasks/lending_contact_spine_sync.py, cron */15); --dry-run still reads while off
	lending_contact_spine_enabled: bool = Field(default=False, env="LENDING_CONTACT_SPINE_ENABLED")
	# G3: GHL calls ended at/after this (ISO time) are flagged by the missing-disposition alert; unset = GHL calls are not
	# flagged (set it once the GHL disposition workflow is live, so calls from before it are not reported)
	lending_ghl_outcomes_live_since: Optional[datetime] = Field(default=None, env="LENDING_GHL_OUTCOMES_LIVE_SINCE")
	# G5 (src/lending/ghl_call_gate.py): tag ndl-do-not-call-now on listed GHL contacts that cannot be called now; off until Dev A's smart lists exclude the tag
	lending_ghl_call_gate_enabled: bool = Field(default=False, env="LENDING_GHL_CALL_GATE_ENABLED")
	# BatchDialer load -> GHL contact sync (src/lending/ghl_load_sync.py): every active dialer load pushed to GHL as a cold contact
	lending_ghl_load_sync_enabled: bool = Field(default=False, env="LENDING_GHL_LOAD_SYNC_ENABLED")
	# R1 0.5 durable inbound (src/lending/inbound/journal.py): webhooks save the raw body to lending.inbound_events first,
	# then process it; a failure goes to webhook_failures and the endpoint still answers 200. Off = endpoints as before
	lending_inbound_journal_enabled: bool = Field(default=False, env="LENDING_INBOUND_JOURNAL_ENABLED")
	# R1 0.5 nightly reconcile (src/tasks/lending_reconciliation.py, acts at 2:xx ET): GHL stages of the NDL pipeline(s) updated in the
	# last 24 h that our current stage lacks are fed through the ghl_stage journal handler. Pipeline ids comma-separated; unset = GHL slot fails
	lending_reconcile_enabled: bool = Field(default=False, env="LENDING_RECONCILE_ENABLED")
	lending_reconcile_ghl_pipeline_ids: str = Field(default="", env="LENDING_RECONCILE_GHL_PIPELINE_IDS")
	# R1 0.5/0.3 gap fix: the GHL tag only LendingFlow leads carry (the intake workflow trigger, client Q36). Empty = the
	# LendingFlow reconcile slot says "not configured" and the watchdog gap check is off.
	lending_reconcile_lf_ghl_tag: str = Field(default="", env="LENDING_RECONCILE_LF_GHL_TAG")
	# JSON {intake body key: GHL custom field id}, e.g. {"loan_amount": "abc123", "lead_id": "def456"}; empty = standard fields only.
	lending_reconcile_lf_field_map: str = Field(default="", env="LENDING_RECONCILE_LF_FIELD_MAP")
	# Morning BatchDialer load of the PropertyRadar pool the bridge stages (src/tasks/lending_pr_dialer_autoload.py,
	# 09:xx and 12:xx ET): only phones not already loaded. The cap is Tracerfy do-not-call credits per ET day (a phone with a
	# fresh check costs nothing); 0 = only phones already checked are loaded
	lending_pr_dialer_autoload_enabled: bool = Field(default=False, env="LENDING_PR_DIALER_AUTOLOAD_ENABLED")
	lending_pr_dialer_autoload_max_scrub_credits: int = Field(default=0, env="LENDING_PR_DIALER_AUTOLOAD_MAX_SCRUB_CREDITS")
	# DNC scrub of numbers on Josh's GHL call lists (src/lending/ghl_list_scrub.py): website and cold leads, never LendingFlow
	lending_ghl_list_scrub_enabled: bool = Field(default=False, env="LENDING_GHL_LIST_SCRUB_ENABLED")
	lending_ghl_list_scrub_max_credits: int = Field(default=100, env="LENDING_GHL_LIST_SCRUB_MAX_CREDITS")  # hard Tracerfy credit cap per hourly run (1 credit per number)
	# David's end-of-day activity post (src/tasks/lending_david_summary.py) to LENDING_DAVID_CHANNEL; off until enabled and the user id is set
	lending_david_summary_enabled: bool = Field(default=False, env="LENDING_DAVID_SUMMARY_ENABLED")
	lending_david_channel: str = Field(default="", env="LENDING_DAVID_CHANNEL")  # #isa-daily channel ID; unset = not posted
	lending_david_ghl_user_id: str = Field(default="", env="LENDING_DAVID_GHL_USER_ID")  # David's GHL user id: his calls, texts and emails
	lending_david_bd_agent_id: str = Field(default="", env="LENDING_DAVID_BD_AGENT_ID")  # David's BatchDialer agent id (CDR agent.id): his BatchDialer calls; unset = no BatchDialer section
	# R1 1.6: David's 6 AM dialer queue check (src/tasks/lending_dialer_queue_check.py) and 2:45 PM scorecard + notes form (src/tasks/lending_caller_scorecard.py); both off until enabled
	lending_dialer_queue_check_enabled: bool = Field(default=False, env="LENDING_DIALER_QUEUE_CHECK_ENABLED")
	lending_caller_scorecard_enabled: bool = Field(default=False, env="LENDING_CALLER_SCORECARD_ENABLED")
	# R1 1.6 G1: 6 AM ET rebuild of David's GHL list tag (src/tasks/lending_david_ghl_list.py); off, and a dry run (log only) until both are changed
	lending_david_ghl_list_enabled: bool = Field(default=False, env="LENDING_DAVID_GHL_LIST_ENABLED")
	lending_david_ghl_list_dry_run: bool = Field(default=True, env="LENDING_DAVID_GHL_LIST_DRY_RUN")
	lending_flagged_tag: str = Field(default="flag-for-josh", env="LENDING_FLAGGED_TAG")  # GHL tag David adds to a lead for Josh (name TBC by client)
	# Retargeting audience export (src/tasks/lending_audience_export.py): nightly hashed files, written only when both are set
	lending_audience_export_enabled: bool = Field(default=False, env="LENDING_AUDIENCE_EXPORT_ENABLED")
	lending_audience_export_dir: Optional[str] = Field(default=None, env="LENDING_AUDIENCE_EXPORT_DIR")
	# Nightly ledger export to Drive (src/tasks/lending_ledger_export.py, Cora brief P1.2): off until both are set; uses
	# LENDING_DRIVE_SERVICE_ACCOUNT_KEY_PATH (else the Sheets key) with the drive scope; the folder is "NDL Ledger Exports", shared with that account
	lending_ledger_export_enabled: bool = Field(default=False, env="LENDING_LEDGER_EXPORT_ENABLED")
	lending_ledger_export_folder_id: str = Field(default="", env="LENDING_LEDGER_EXPORT_FOLDER_ID")
	# P2.5: the 7:20pm closing scoreboard's numbers to Drive (scoreboard.csv in the same folder); needs the folder id above
	lending_scoreboard_export_enabled: bool = Field(default=False, env="LENDING_SCOREBOARD_EXPORT_ENABLED")
	# P1.3: a "Deal" reply to an NDL cold email creates the GHL contact + pipeline card and swaps ndl-cold for
	# ndl-instantly-interested (src/lending/instantly_ghl_handoff.py). Off until Josh confirms (open question P1.3 #1).
	lending_instantly_ghl_handoff_enabled: bool = Field(default=False, env="LENDING_INSTANTLY_GHL_HANDOFF_ENABLED")
	# P1.4: when true, a rejection counts against graduation: (edited + rejected) / (approved + rejected) must be under 10%
	# (src/lending/standing_sends.py). Off until Josh confirms (open question P1.4 #1); off = the brief's rule.
	lending_graduation_count_rejections: bool = Field(default=False, env="LENDING_GRADUATION_COUNT_REJECTIONS")
	# Cora P3.1 daily FA export (src/tasks/lending_fa_export.py): one CSV a day into Drive "FA Exports";
	# the GHL push (contacts tagged NDL) has its own switch.
	lending_fa_export_enabled: bool = Field(default=False, env="LENDING_FA_EXPORT_ENABLED")
	lending_fa_export_folder_id: str = Field(default="", env="LENDING_FA_EXPORT_FOLDER_ID")
	lending_fa_export_ghl_enabled: bool = Field(default=False, env="LENDING_FA_EXPORT_GHL_ENABLED")
	# T1 cold-email creator (src/tasks/lending_cold_email_creator.py): one send_email agent job per cold lead with an
	# email. Daily cap = jobs filed per ET day; raise it as the sending domain warms up.
	lending_cold_email_creator_enabled: bool = Field(default=False, env="LENDING_COLD_EMAIL_CREATOR_ENABLED")
	lending_cold_email_daily_cap: int = Field(default=25, ge=0, env="LENDING_COLD_EMAIL_DAILY_CAP")
	# Daily Florida real estate LLC export (src/tasks/sunbiz_re_llc_export.py): off until enabled with a Drive folder
	# shared with the lending Drive service account. SFTP: the state's public data server (login published on
	# dos.fl.gov Daily Data; kept in .env, not in code).
	sunbiz_re_llc_export_enabled: bool = Field(default=False, env="SUNBIZ_RE_LLC_EXPORT_ENABLED")
	lending_sunbiz_llc_export_folder_id: str = Field(default="", env="LENDING_SUNBIZ_LLC_EXPORT_FOLDER_ID")
	# Tracerfy lookup of a person at each new LLC, for cold email (src/tasks/sunbiz_llc_trace.py). Off until enabled. The cap is
	# the most it may spend in one run, counted as if every lookup hit (2 cents each); 100 = 50 lookups, a pilot-sized day; 0 = no lookups.
	sunbiz_llc_trace_enabled: bool = Field(default=False, env="SUNBIZ_LLC_TRACE_ENABLED")
	sunbiz_llc_trace_max_cost_cents: int = Field(default=100, ge=0, env="SUNBIZ_LLC_TRACE_MAX_COST_CENTS")
	sunbiz_sftp_host: str = Field(default="sftp.floridados.gov", env="SUNBIZ_SFTP_HOST")
	sunbiz_sftp_username: str = Field(default="", env="SUNBIZ_SFTP_USERNAME")
	sunbiz_sftp_password: Optional[SecretStr] = Field(default=None, env="SUNBIZ_SFTP_PASSWORD")
	sunbiz_sftp_host_key: str = Field(default="", env="SUNBIZ_SFTP_HOST_KEY")  # "" = config/sunbiz_re_llc.SFTP_HOST_KEY
	# Drive service account (shared with the P1.1 job queue); blank = LENDING_SHEETS_SERVICE_ACCOUNT_KEY_PATH
	lending_drive_service_account_key_path: str = Field(default="", env="LENDING_DRIVE_SERVICE_ACCOUNT_KEY_PATH")
	# Opt-out mailbox listener (src/lending/email_opt_out.py): reads mail sent to LENDING_OPTOUT_ADDRESS over IMAP.
	# The mailbox is either a dedicated optout@ mailbox or the one optout@ forwards into; off while user or password is unset.
	lending_optout_imap_host: str = Field(default="imap.porkbun.com", env="LENDING_OPTOUT_IMAP_HOST")
	lending_optout_imap_port: int = Field(default=993, env="LENDING_OPTOUT_IMAP_PORT")
	lending_optout_imap_user: str = Field(default="", env="LENDING_OPTOUT_IMAP_USER")
	lending_optout_imap_password: Optional[SecretStr] = Field(default=None, env="LENDING_OPTOUT_IMAP_PASSWORD")
	lending_optout_address: str = Field(default="optout@nextdeallending.com", env="LENDING_OPTOUT_ADDRESS")
	lending_sheets_service_account_key_path: str = Field(default="", env="LENDING_SHEETS_SERVICE_ACCOUNT_KEY_PATH")
	lending_disposition_sheet_id: str = Field(default="", env="LENDING_DISPOSITION_SHEET_ID")
	lending_disposition_sheet_tab: str = Field(default="Dispositions", env="LENDING_DISPOSITION_SHEET_TAB")
	# Call-One soft approval PDF (T-08): off until Josh approves the template and the calculation inputs.
	lending_soft_approval_enabled: bool = Field(default=False, env="LENDING_SOFT_APPROVAL_ENABLED")
	# Lender rules read from lending.lender_rule_values (T-05): off until the table is migrated and seeded; off = config/lender_matrix.py.
	lending_rules_from_db: bool = Field(default=False, env="LENDING_RULES_FROM_DB")
	# Who may open and submit the after-call form (B11: Josh only until he names callers). Comma-separated Slack
	# user ids; when empty it falls back to LENDING_CORA_APPROVER_USER_IDS; when both are empty nobody may.
	lending_soft_approval_user_ids: str = Field(default="", env="LENDING_SOFT_APPROVAL_USER_IDS")
	lending_slack_signing_secret: Optional[SecretStr] = Field(default=None, env="LENDING_SLACK_SIGNING_SECRET")  # verifies Slack interactivity posts to lending-api
	# ── Lending Cora agent (packages/agent_core, systemd fa-lending-cora) ──
	# Cora has her own Slack app, connected over Socket Mode from fa-lending-cora (no public endpoint).
	# Approvers are the only users whose clicks release an external send, so keep that list to Josh's Slack user id.
	lending_cora_slack_bot_token: Optional[SecretStr] = Field(default=None, env="LENDING_CORA_SLACK_BOT_TOKEN")  # xoxb- of Cora's own app
	lending_cora_slack_app_token: Optional[SecretStr] = Field(default=None, env="LENDING_CORA_SLACK_APP_TOKEN")  # xapp- (connections:write) for Socket Mode
	lending_cora_channel: str = Field(default="", env="LENDING_CORA_CHANNEL")  # #cora: chat, digests, hold summary, halt, audit posts
	lending_cora_approvals_channel: str = Field(default="", env="LENDING_CORA_APPROVALS_CHANNEL")  # #approvals: Approve/Revise/Reject cards; required for Cora
	lending_deals_channel: str = Field(default="", env="LENDING_DEALS_CHANNEL")  # #deals: R-1 routing posts and buttons; unset = not posted
	lending_cora_approver_user_ids: str = Field(default="", env="LENDING_CORA_APPROVER_USER_IDS")  # comma-separated Slack user ids
	lending_cora_operator_user_ids: str = Field(default="", env="LENDING_CORA_OPERATOR_USER_IDS")  # may chat, may not approve
	lending_cora_model: str = Field(default="claude-sonnet-5-5", env="LENDING_CORA_MODEL")
	lending_cora_pending_action_ttl_hours: int = Field(default=72, env="LENDING_CORA_PENDING_ACTION_TTL_HOURS")  # unapproved drafts expire after this
	lending_cora_calendar_id: str = Field(default="", env="LENDING_CORA_CALENDAR_ID")
	lending_cora_calendar_service_account_key_path: str = Field(default="", env="LENDING_CORA_CALENDAR_SERVICE_ACCOUNT_KEY_PATH")
	# P1.1 agent job queue (src/lending/agent_jobs): agents drop job files in Drive "NDL Jobs/inbox", Cora cards them
	# and writes receipts to "NDL Jobs/done". Off until enabled; the folders must sit in a Shared Drive (a service
	# account cannot create files in a personal My Drive). The key may be the same file as the Sheets one.
	lending_agent_jobs_enabled: bool = Field(default=False, env="LENDING_AGENT_JOBS_ENABLED")
	lending_drive_service_account_key_path: str = Field(default="", env="LENDING_DRIVE_SERVICE_ACCOUNT_KEY_PATH")
	lending_jobs_inbox_folder_id: str = Field(default="", env="LENDING_JOBS_INBOX_FOLDER_ID")
	lending_jobs_processed_folder_id: str = Field(default="", env="LENDING_JOBS_PROCESSED_FOLDER_ID")
	lending_jobs_done_folder_id: str = Field(default="", env="LENDING_JOBS_DONE_FOLDER_ID")
	# P1.1 cold email through NDL's Instantly workspace, with the same LENDING_INSTANTLY_API_KEY / _BASE_URL as P1.3
	# (defined above). Cold email stays off until the key, the passthrough campaign id and the footer postal address
	# (CAN-SPAM) are all set.
	lending_instantly_campaign_id: str = Field(default="", env="LENDING_INSTANTLY_CAMPAIGN_ID")
	# More NDL campaign ids (comma separated) whose replies reach Cora, besides the passthrough campaign above. Events from
	# any other campaign in the shared Instantly workspace are ignored (src/lending/instantly_webhook.py).
	lending_instantly_extra_campaign_ids: str = Field(default="", env="LENDING_INSTANTLY_EXTRA_CAMPAIGN_IDS")
	# Public host of NDL's cold-email unsubscribe link, e.g. https://api.nextdeallending.com (served by lending-api at
	# /api/lending/email/unsubscribe). Unset = cold email stays off: the link must never point at the Forced Action host.
	lending_unsubscribe_base_url: str = Field(default="", env="LENDING_UNSUBSCRIBE_BASE_URL")
	# P1.4 (Q19): a graduated agent message sends without a card only when its wording matches wording Josh approved for that
	# template (names and numbers filled in); anything else gets an approval card. Off until Josh confirms.
	lending_graduated_approved_wording_only: bool = Field(default=False, env="LENDING_GRADUATED_APPROVED_WORDING_ONLY")
	lending_instantly_sender_email: str = Field(default="", env="LENDING_INSTANTLY_SENDER_EMAIL")
	lending_email_footer_brand: str = Field(default="Next Deal Lending", env="LENDING_EMAIL_FOOTER_BRAND")
	lending_email_footer_postal_address: str = Field(default="", env="LENDING_EMAIL_FOOTER_POSTAL_ADDRESS")
	lending_email_footer_phone: str = Field(default="(656) 221-1100", env="LENDING_EMAIL_FOOTER_PHONE")
	# ── Meta Conversions API (CAPI) — S2 ────────────────────────────────────
	# Server-side Purchase reporting for closed-loop Meta ad attribution.
	# Feature-gated and OFF by default — when disabled, or when pixel_id /
	# access_token is missing, the CAPI call is skipped safely and never
	# affects checkout, subscription activation, lead-pack fulfillment, or
	# Stripe webhook processing. test_event_code is only included in the Meta
	# payload when meta_capi_test_mode is True.
	meta_capi_enabled: bool = Field(default=False, env="META_CAPI_ENABLED")
	meta_capi_test_mode: bool = Field(default=False, env="META_CAPI_TEST_MODE")
	meta_pixel_id: Optional[str] = Field(default=None, env="META_PIXEL_ID")
	meta_access_token: Optional[SecretStr] = Field(default=None, env="META_ACCESS_TOKEN")
	meta_test_event_code: Optional[str] = Field(default=None, env="META_TEST_EVENT_CODE")
	meta_graph_api_version: str = Field(default="v17.0", env="META_GRAPH_API_VERSION")


	# ── Task 5.2 — Programmatic SEO Engine ──────────────────────────────────
	# Sitemap-first discovery only (ADR 0022); the optional Google Indexing API
	# integration was dropped — unsupported for content pages, was a dead stub.
	seo_eligibility_floor: int = Field(default=25, env="SEO_ELIGIBILITY_FLOOR")
	seo_output_dir: str = Field(default="dist/seo/florida", env="SEO_OUTPUT_DIR")
	seo_site_base_url: str = Field(default="https://forcedactionleads.com", env="SEO_SITE_BASE_URL")
	seo_retire_hysteresis_runs: int = Field(default=2, env="SEO_RETIRE_HYSTERESIS_RUNS")

	# ── FA Max WP-2 — Slack Operating Queues & Send Governance ───────────────
	# 10DLC registration must be confirmed before ANY FA Max SMS can be sent.
	# Defaults to False (fail-closed). Flip to True only after 10DLC campaign
	# registration is complete and confirmed with Telnyx/carrier.
	fa_max_10dlc_registered: bool = Field(default=False, env="FA_MAX_10DLC_REGISTERED")

	# Lane-specific Slack channels for FA Max operating queues.
	# Empty string = channel not configured; relay will no-op the post (same
	# as existing relay_slack_channel behaviour when unconfigured).
	fa_max_slack_channel_money: str = Field(default="", env="FA_MAX_SLACK_CHANNEL_MONEY")
	fa_max_slack_channel_exceptions: str = Field(default="", env="FA_MAX_SLACK_CHANNEL_EXCEPTIONS")
	fa_max_slack_channel_relationships: str = Field(default="", env="FA_MAX_SLACK_CHANNEL_RELATIONSHIPS")
	# Command Center channel restriction (WP-T2-6 addendum Task 21). Unset =
	# not yet configured, so the restriction fails open (see
	# _reject_if_wrong_command_channel / _listen_channel). Also the channel
	# the WP-T2-12 LLM responder points CC_QUERY messages to.
	fa_max_slack_cc_channel: Optional[str] = Field(default=None, env="FA_MAX_SLACK_CC_CHANNEL")
	# When True: Relay listener owns the sole Socket Mode connection; it forwards
	# CC channel messages to cc:events and Cora's worker opens no socket.
	# Default False so the flag must be explicitly enabled post-deploy (see rollout
	# guide in FA Max Slack Single-Socket Fix v2.md). Set to True only after
	# confirming no developer machine holds an extra prod-token connection.
	fa_max_slack_single_socket: bool = Field(default=False, env="FA_MAX_SLACK_SINGLE_SOCKET")

	# WP-T2-11: minimum expected revenue (cents) for an in-box opportunity to be green.
	# Confirm launch value with Josh; placeholder = $150 commission dollars (15% × ~$1k).
	fa_max_gyr_green_min_expected_revenue_cents: int = Field(
		default=15000, env="FA_MAX_GYR_GREEN_MIN_EXPECTED_REVENUE_CENTS"
	)
	fa_max_backflip_feed_max_age_hours: int = Field(default=24, ge=1, env="FA_MAX_BACKFLIP_FEED_MAX_AGE_HOURS")
	fa_max_backflip_feed_adapter: str = Field(default="csv", env="FA_MAX_BACKFLIP_FEED_ADAPTER")
	# WP-T3-1: how long a Revise / Log-call tap waits for the approver's next message.
	fa_max_pending_slot_ttl_min: int = Field(default=15, ge=1, env="FA_MAX_PENDING_SLOT_TTL_MIN")
	# WP-T3-1: voice-note transcription via OpenAI Whisper.
	openai_api_key: Optional[SecretStr] = Field(default=None, env="OPENAI_API_KEY")
	fa_max_whisper_model: str = Field(default="whisper-1", env="FA_MAX_WHISPER_MODEL")
	fa_max_voice_max_bytes: int = Field(default=25_000_000, ge=1, env="FA_MAX_VOICE_MAX_BYTES")
	# "local" = self-hosted faster-whisper (audio never leaves the box); "openai" = Whisper API.
	fa_max_transcriber: Literal["local", "openai"] = Field(default="local", env="FA_MAX_TRANSCRIBER")
	# small.en benchmarked on prod (4 vCPU, load ~12): 12.5s per 80s note, names/addresses clean.
	fa_max_local_whisper_model: str = Field(default="small.en", env="FA_MAX_LOCAL_WHISPER_MODEL")
	fa_max_local_whisper_threads: int = Field(default=2, ge=1, env="FA_MAX_LOCAL_WHISPER_THREADS")
	backflip_webhook_secret: Optional[SecretStr] = Field(default=None, env="BACKFLIP_WEBHOOK_SECRET")

	# PropertyRadar lead handoff into FA Max. Both default off: contact rules
	# stay off until the consent policy for these leads is decided, and the
	# thin path limits handoff to the counties in config/property_radar_handoff.py.
	property_radar_contact_rules_enabled: bool = Field(default=False, env="PROPERTY_RADAR_CONTACT_RULES_ENABLED")
	property_radar_thin_path_only: bool = Field(default=False, env="PROPERTY_RADAR_THIN_PATH_ONLY")

	# ── FA Max WP-T2-1 — Own-Lane Send Infrastructure ────────────────────────
	# "fake" (default) = every FA Max relay send goes through the in-memory
	# FakeInstantly/FakeTelnyx recorders in src/services/relay/fakes.py — no
	# network, no credentials, safe for every developer's tests and for local
	# dev. "live" = real Instantly/Telnyx calls. Flip only once the dedicated
	# outreach domain, DNS auth, and 10DLC registration are confirmed; this
	# flag does not itself replace the fa_max_10dlc_registered SMS gate below.
	fa_max_relay_send_mode: str = Field(default="fake", env="FA_MAX_RELAY_SEND_MODE")

	# Code-review finding (WP-T2-1, third round): flipping fa_max_relay_send_
	# mode to "live" alone must NOT auto-release the backlog of items
	# approved during the weeks-long warmup ramp while the lane was still in
	# fake mode -- their content or the underlying business decision behind
	# them may be stale by go-live. This flag is a SEPARATE, deliberate
	# confirmation (mirrors fa_max_10dlc_registered's manual, defaults-closed
	# pattern): relay.guards defers every FA Max item, regardless of channel,
	# until BOTH this and fa_max_relay_send_mode == "live" are true.
	#
	# What this flag does NOT do (code-review clarification, fourth round):
	# an earlier per-item Slack approval (relay_approval_queue.decided_by/
	# decided_at/decision_interaction_id -- WP-2's existing MONEY-lane
	# approve/reject flow) is NOT the same review this flag certifies. Josh
	# may have approved a message weeks before the lane was even ready to
	# send it. This flag only enforces that SOME go-live review happened; it
	# does not perform or record one. Before setting it true, the operator
	# enabling live sending must, as a manual go-live procedure (no UI or
	# code support exists for this -- deliberately, per WP-T2-1's scope):
	#   1. List every FA Max row still in 'approved' status (the backlog).
	#   2. Check each one's content and original approval date for staleness.
	#   3. If any approved item is stale, keep this flag false until those
	#      items are safely removed from the approved queue. The existing
	#      Slack Approve/Reject buttons only decide pending items; they cannot
	#      reject an item that is already approved. No approved-item cancellation
	#      workflow exists here. Once this flag is true, the next sweep can
	#      dispatch every remaining approved row, oldest first, up to the
	#      daily ceiling.
	#   4. Record who ran this review and when, outside this flag (e.g. in
	#      the go-live runbook/incident channel) -- this flag is a boolean,
	#      not an audit trail.
	# A real per-item release/reject mechanism was explicitly scoped OUT for
	# WP-T2-1 (2026-09 decision) in favor of this manual procedure plus the
	# single flag; do not read its existence as proof the review happened.
	fa_max_send_backlog_release_confirmed: bool = Field(
		default=False, env="FA_MAX_SEND_BACKLOG_RELEASE_CONFIRMED"
	)

	# ── FA Max WP-T2-2 — Bounded Agent Runtime & Autonomous Dispatch ─────────
	# Fail-closed gate on relay.queue.enqueue(auto_authorize=True). Mirrors
	# fa_max_10dlc_registered's manual, defaults-closed pattern: even an agent
	# that has graduated past its tier's send/edit-rate/funded-loan threshold
	# (fa_max_autonomy.check_tier_gate) must NOT be dispatched autonomously
	# until this flag is explicitly true. It exists because autonomous
	# dispatch (no human Slack approval in the loop) is not yet covered by
	# docs/constitutions/cora.md's drafts-only constitution -- see the
	# proposed amendment at
	# docs/constitutions/cora_autonomy_amendment_proposed.md, awaiting Josh's
	# direct sign-off per that constitution's own amendment rule. Until this
	# flag is flipped, the FA Max tool registry's send-gate check always
	# falls back to the human-approval path (auto_authorize=False),
	# regardless of tier graduation.
	fa_max_autonomous_dispatch_confirmed: bool = Field(
		default=False, env="FA_MAX_AUTONOMOUS_DISPATCH_CONFIRMED"
	)

	# ── WP-GL-10 — Booking confirmations and reminders ───────────────────────
	# Texts go through GoHighLevel only (src/lending/ghl_sms.py, same account and number as
	# WP-GL-9). Off until the 10DLC registration clears; the worker then records every due text
	# as skipped_text_not_enabled instead of sending. Separate from MISSED_CALL_TEXT_ENABLED so
	# each message family has its own off switch (open question: one switch or two).
	booking_reminder_text_enabled: bool = Field(default=False, env="BOOKING_REMINDER_TEXT_ENABLED")
	# Email fallback (B4) stays off until hello@nextdeallending.com has a sender behind it
	# (Porkbun DNS + Google Workspace are not provisioned). Off = recorded as skipped, never "sent".
	booking_reminder_email_enabled: bool = Field(default=False, env="BOOKING_REMINDER_EMAIL_ENABLED")
	# Reschedule link added to the 90-minute text and email. Unset or blank = approved wording unchanged.
	lending_reschedule_url: Optional[str] = Field(default=None, env="LENDING_RESCHEDULE_URL")

	@field_validator("lending_reschedule_url", mode="before")
	@classmethod
	def _https_reschedule_url(cls, value):
		if value is None:
			return None
		url = str(value).strip()
		if not url:
			return None
		if not url.startswith("https://") or any(c.isspace() for c in url):
			raise ValueError("LENDING_RESCHEDULE_URL must be a single https:// URL")
		return url

	@field_validator("lending_alarm_hours_start", "lending_alarm_hours_end", mode="before")
	@classmethod
	def _alarm_hours_hhmm(cls, value):
		raw = str(value).strip()
		try:
			parsed = datetime.strptime(raw, "%H:%M")
		except ValueError as exc:
			raise ValueError("LENDING_ALARM_HOURS_START / _END must be HH:MM (24h), e.g. 09:00 or 19:15") from exc
		return parsed.strftime("%H:%M")

	@model_validator(mode="after")
	def _alarm_hours_order(self):
		if self.lending_alarm_hours_start >= self.lending_alarm_hours_end:
			raise ValueError("LENDING_ALARM_HOURS_START must be before LENDING_ALARM_HOURS_END")
		return self

	@field_validator(
		"lending_call_window_local_start", "lending_call_window_local_end",
		"lending_call_window_et_start", "lending_call_window_et_end", mode="before",
	)
	@classmethod
	def _call_window_hhmm(cls, value):
		raw = str(value).strip()
		try:
			parsed = datetime.strptime(raw, "%H:%M")
		except ValueError as exc:
			raise ValueError("LENDING_CALL_WINDOW_* must be HH:MM (24h), e.g. 09:00 or 19:15") from exc
		return parsed.strftime("%H:%M")

	@model_validator(mode="after")
	def _call_window_order(self):
		if not self.lending_call_window_local_start < self.lending_call_window_local_end:
			raise ValueError("LENDING_CALL_WINDOW_LOCAL_START must be before LENDING_CALL_WINDOW_LOCAL_END")
		if not self.lending_call_window_et_start < self.lending_call_window_et_end:
			raise ValueError("LENDING_CALL_WINDOW_ET_START must be before LENDING_CALL_WINDOW_ET_END")
		return self
	# Verified GHL sending address for those emails (hello@nextdeallending.com). Unset = no email sender.
	lending_ghl_email_from: Optional[str] = Field(default=None, env="LENDING_GHL_EMAIL_FROM")
	# Emails to a LendingFlow lead (every one, first touch included) are From LENDING_LENDINGFLOW_EMAIL_FROM (David) with
	# a blind copy to LENDING_LENDINGFLOW_EMAIL_BCC (Josh; comma-separated, never CC). Either unset or invalid = no
	# email to a LendingFlow lead is sent (src/lending/email_identity.py). Other recipients keep LENDING_GHL_EMAIL_FROM.
	lending_lendingflow_email_from: str | None = Field(default=None, env="LENDING_LENDINGFLOW_EMAIL_FROM")
	lending_lendingflow_email_bcc: str = Field(default="", env="LENDING_LENDINGFLOW_EMAIL_BCC")
	# Logs the key paths (never values) of each incoming lending GHL webhook, to confirm the real field names.
	lending_ghl_log_payload_shape: bool = Field(default=False, env="LENDING_GHL_LOG_PAYLOAD_SHAPE")
	# A failed caller check cancels the AI-booked GHL appointment (frees Josh's slot). Off until the end-to-end test.
	lending_ghl_release_slot_enabled: bool = Field(default=False, env="LENDING_GHL_RELEASE_SLOT_ENABLED")
	# Which GHL appointment field marks a Conversation-AI booking (dotted path, e.g. "appointment.source")
	# and its values (comma-separated). Unset: a booking with no booker counts as AI-booked (today's rule).
	# Set it once LENDING_GHL_LOG_PAYLOAD_SHAPE has shown the real field; then Nurture cancels only AI bookings.
	lending_ghl_ai_source_path: Optional[str] = Field(default=None, env="LENDING_GHL_AI_SOURCE_PATH")
	lending_ghl_ai_source_values: str = Field(default="", env="LENDING_GHL_AI_SOURCE_VALUES")


@lru_cache
def get_settings() -> AppSettings:
	"""Load and cache settings so expensive validation runs once."""

	return AppSettings()


settings = get_settings()
