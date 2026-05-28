# Kalshi Compliance Guide - Trading Rules & Regulations

## Overview

Kalshi is a **CFTC-regulated Designated Contract Market (DCM)**. All trading activity must comply with:
1. **Commodity Exchange Act (CEA)**
2. **CFTC Regulations**
3. **Kalshi Rulebook** (Chapter 5.15 - Prohibited Transactions and Activities)
4. **Kalshi Member Agreement**
5. **Kalshi API Developer Agreement**

This document outlines compliance requirements for automated trading bots.

## Critical Compliance Requirements

### 1. **Prohibited Trading Activities**

The following activities are **STRICTLY PROHIBITED** and may result in account suspension, fines, or criminal prosecution:

#### A. Market Manipulation (CEA Section 6(c)(1))
- ❌ **Spoofing**: Placing orders with intent to cancel before execution
- ❌ **Layering**: Creating false market depth to manipulate prices
- ❌ **Wash Trading**: Trading with yourself or coordinated parties
- ❌ **Pre-arranged Trading**: Non-competitive trades arranged in advance
- ❌ **Price Manipulation**: Artificially inflating or deflating prices
- ❌ **Cornering/Squeezing**: Accumulating positions to control market

#### B. Insider Trading (CEA Section 6(c)(1), Regulation 180.1)
- ❌ **Material Non-Public Information (MNPI)**: Trading on confidential information
- ❌ **Source Agency Prohibition**: Trading on contracts where you have influence over the outcome
- ❌ **Misappropriation**: Using information obtained through breach of duty

**Real Examples from CFTC Advisory (Feb 2026)**:
- Political candidate trading on own candidacy → $2,246 penalty + 5-year ban
- Trader using leaked YouTube video info → $20,398 penalty + 2-year ban

#### C. Disruptive Trading Practices (CEA Section 4c(a)(5))
- ❌ **Excessive Messaging**: Overwhelming the exchange with orders/cancellations
- ❌ **Quote Stuffing**: Rapid order placement/cancellation to slow down others
- ❌ **Momentum Ignition**: Creating artificial price movements
- ❌ **Disorderly Trading**: Conduct that disrupts fair and orderly markets

#### D. Fraudulent Conduct
- ❌ **False Information**: Providing inaccurate account or trading information
- ❌ **Unauthorized Access**: Using another person's account
- ❌ **Circumventing Controls**: Bypassing position limits or risk controls

### 2. **API Rate Limits**

**CRITICAL**: Exceeding rate limits may be considered disruptive trading.

#### Rate Limit Tiers

| Tier | Read Budget (tokens/sec) | Write Budget (tokens/sec) |
|------|-------------------------|--------------------------|
| Basic | 200 | 100 |
| Advanced | 300 | 300 |
| Premier | 1,000 | 1,000 |
| Paragon | 2,000 | 2,000 |
| Prime | 4,000 | 4,000 |

#### Token Costs
- **Most requests**: 10 tokens
- **Order placement**: 10 tokens per order
- **Order cancellation**: 2 tokens per order
- **Batch orders**: Billed per item (25 orders = 250 tokens)

#### Rate Limit Response
```json
HTTP 429 Too Many Requests
{"error": "too many requests"}
```

**Compliance Requirement**: Implement exponential backoff on 429 errors.

#### Burst Capacity
- Write bucket holds 2 seconds of budget (except Basic tier: 1 second)
- Allows bursts above per-second rate
- Useful for event-driven trading

**This Bot's Implementation**:
- ✅ Respects token-bucket rate limits using account limits and endpoint token costs
- ✅ Implements exponential backoff on 429 errors
- ✅ Treats batch order endpoints as per-item token spend, not discounted requests
- ✅ Uses WebSocket market data so normal orderbook updates do not spend REST read tokens
- ✅ Tracks token spend and available bucket capacity

### 3. **Position Limits & Accountability**

#### Position Accountability Levels
- Kalshi may impose limits on positions exceeding accountability thresholds
- Must provide justification for large positions upon request
- Market makers have 10× higher limits on contracts with quoting obligations

#### Position Limits
- Kalshi can impose hard position limits to prevent manipulation
- Limits vary by contract and market conditions
- Exceeding limits may result in forced liquidation

**This Bot's Implementation**:
- ✅ Configurable `MAX_POSITION_SIZE` and `MAX_TOTAL_EXPOSURE`
- ✅ Position tracking to avoid exceeding limits
- ⚠️ **User Responsibility**: Monitor positions and adjust limits

### 4. **Order Entry Requirements**

#### Client Order ID (UUID4)
- **REQUIRED**: Every order must have unique `client_order_id`
- Prevents duplicate orders from network retries
- Use UUID4 format
- Store locally to track orders

**This Bot's Implementation**:
- ✅ Generates UUID4 for every order
- ✅ Tracks pending orders to prevent duplicates

#### Order Controls
- Must implement adequate controls to prevent excessive messaging
- Order rate limiter caps orders per second per member
- Automated systems must have kill switches

**This Bot's Implementation**:
- ✅ Rate limiting on order submission
- ✅ Configurable `MAX_CONCURRENT_ORDERS`
- ⚠️ **User Responsibility**: Implement manual kill switch (stop bot)

#### Self-Trade Prevention
- `taker_at_cross`: Cancels taker order when matching own order
- `maker`: Cancels resting maker order and continues matching

**This Bot's Implementation**:
- ✅ Uses `taker_at_cross` by default
- Prevents wash trading with yourself

### 5. **Member Obligations**

#### A. Rulebook Compliance
- Must read, understand, and accept Kalshi Rulebook
- Rulebook governs in case of conflict with other agreements
- Subject to Kalshi jurisdiction and arbitration

#### B. Information Accuracy
- Provide accurate account information
- Update contact information promptly
- Respond to Kalshi inquiries within 5 business days

#### C. System Security
- Maintain adequate information security
- Protect API keys and private keys
- Use industry-standard security practices

**This Bot's Implementation**:
- ✅ Stores API keys securely (environment variables)
- ✅ Uses RSA-PSS signing for authentication
- ⚠️ **User Responsibility**: Secure `.env` file and private key

#### D. Monitoring & Recordkeeping
- Kalshi may record all communications
- Must retain records per CFTC Regulation 1.35
- Subject to audit and surveillance

### 6. **Emergency Powers**

Kalshi may take emergency action without prior notice:
- Suspend trading
- Modify position limits
- Cancel orders
- Liquidate positions
- Halt API access

**Triggers for Emergency Action**:
- Market manipulation or attempted manipulation
- System failures or security breaches
- Regulatory actions
- Natural disasters or terrorism
- Unusual market conditions

**This Bot's Implementation**:
- ✅ Handles trading halts gracefully
- ✅ Logs all errors and unusual conditions
- ⚠️ **User Responsibility**: Monitor bot during market stress

### 7. **Market Maker Programs**

Kalshi operates market maker programs with special benefits:
- Fee discounts and rebates
- Higher position limits
- Order protection (cancel-on-disconnect)
- Greater API throughput

**Important**: Market makers have advantages over regular members. This is disclosed and permitted under Kalshi rules.

**This Bot**: Not a market maker - competes with market makers.

## Compliance Best Practices

### 1. **Legitimate Trading Strategy**
✅ **This bot implements legitimate latency arbitrage**:
- Uses publicly available Pinnacle odds
- Compares to publicly available Kalshi prices
- Trades on genuine price discrepancies
- No manipulation, spoofing, or wash trading

### 2. **Respect Rate Limits**
✅ **This bot respects rate limits**:
- Implements token-bucket rate limiting from Kalshi account limits
- Uses exponential backoff on 429 errors
- Selective execution (prioritizes best opportunities)
- Counts batch order endpoints per item

### 3. **Avoid Excessive Messaging**
✅ **This bot avoids excessive messaging**:
- Selective execution (not every edge)
- Minimum edge threshold (filters noise)
- Opportunity scoring (prioritizes quality)
- Configurable execution frequency

### 4. **Transparent Operation**
✅ **This bot operates transparently**:
- Comprehensive logging
- Dry-run mode for testing
- Clear documentation
- No hidden functionality

### 5. **Risk Management**
✅ **This bot implements risk management**:
- Position limits
- Daily loss limits
- Stop-loss thresholds
- Correlated exposure limits

### 6. **No Prohibited Activities**
✅ **This bot does NOT**:
- Trade on insider information
- Manipulate prices
- Engage in wash trading
- Spoof or layer orders
- Exceed position limits
- Violate rate limits

## Regulatory Risks

### Low Risk (Permitted)
✅ **Latency arbitrage using public information**
- Comparing public Pinnacle odds to public Kalshi prices
- Trading on genuine price discrepancies
- Using official Kalshi API
- Respecting rate limits and rules

### Medium Risk (Requires Caution)
⚠️ **High-frequency trading**
- May trigger rate limits
- May be flagged for review
- Requires robust controls
- **Mitigation**: Selective execution, rate limiting

⚠️ **Large positions**
- May exceed position accountability levels
- May be asked to justify positions
- **Mitigation**: Position limits, exposure caps

### High Risk (Prohibited)
❌ **Market manipulation**
- Spoofing, layering, wash trading
- **Consequence**: Account suspension, fines, criminal prosecution

❌ **Insider trading**
- Trading on non-public information
- **Consequence**: Account suspension, fines, criminal prosecution

❌ **Excessive messaging**
- Overwhelming exchange with orders
- **Consequence**: Rate limiting, account suspension

## Compliance Checklist

### Before Running Bot
- [ ] Read and accept Kalshi Rulebook
- [ ] Read and accept Kalshi Member Agreement
- [ ] Read and accept Kalshi API Developer Agreement
- [ ] Understand prohibited trading activities
- [ ] Configure position limits appropriately
- [ ] Configure rate limits appropriately
- [ ] Test in dry-run mode first
- [ ] Secure API keys and private key
- [ ] Set up monitoring and alerts

### During Operation
- [ ] Monitor for rate limit errors (429)
- [ ] Monitor position sizes
- [ ] Monitor daily P&L
- [ ] Review logs regularly
- [ ] Respond to Kalshi inquiries promptly
- [ ] Report any system issues
- [ ] Stop bot if unusual conditions occur

### Ongoing Compliance
- [ ] Keep Rulebook knowledge current
- [ ] Update bot for rule changes
- [ ] Maintain accurate account information
- [ ] Retain trading records
- [ ] Cooperate with Kalshi audits
- [ ] Report suspicious activity

## Disclaimer

**This bot is provided for educational purposes only.**

- ⚠️ **User Responsibility**: You are solely responsible for compliance with all applicable laws and regulations
- ⚠️ **No Legal Advice**: This document does not constitute legal advice
- ⚠️ **Consult Professionals**: Consult with legal and compliance professionals before trading
- ⚠️ **Read Official Documents**: Always refer to official Kalshi Rulebook and Member Agreement
- ⚠️ **Trading Risks**: Trading involves substantial risk of loss

## Key Regulatory Documents

### Official Kalshi Documents
1. **Kalshi Rulebook**: https://kalshi.com/regulatory/rulebook
2. **Member Agreement**: https://kalshi.com/docs/kalshi-member-agreement.pdf
3. **API Developer Agreement**: https://kalshi.com/developer-agreement
4. **Market Integrity Hub**: https://kalshi.com/market-integrity/prohibited-trading

### CFTC Documents
1. **Commodity Exchange Act (CEA)**: https://www.cftc.gov/LawRegulation/CommodityExchangeAct/index.htm
2. **CFTC Regulations**: https://www.cftc.gov/LawRegulation/CFTCRegulations/index.htm
3. **CFTC Advisory on Kalshi Enforcement (Feb 2026)**: https://www.cftc.gov/media/13351/Enf_AdvisoryKalshi022526/download

### API Documentation
1. **Rate Limits**: https://docs.kalshi.com/getting_started/rate_limits
2. **Quick Start**: https://docs.kalshi.com/getting_started/quick_start_create_order
3. **API Reference**: https://docs.kalshi.com/

## Summary

### ✅ This Bot is Compliant Because:
1. Uses legitimate latency arbitrage strategy
2. Respects rate limits with exponential backoff
3. Implements position and risk limits
4. Uses proper order controls (UUID4, self-trade prevention)
5. Operates transparently with comprehensive logging
6. Does not engage in prohibited activities

### ⚠️ User Responsibilities:
1. Read and accept all Kalshi agreements
2. Configure limits appropriately for your account
3. Monitor bot operation continuously
4. Secure API keys and private key
5. Respond to Kalshi inquiries promptly
6. Stop bot if unusual conditions occur
7. Maintain compliance with all rules

### 🚫 Never Do:
1. Trade on insider information
2. Manipulate prices or markets
3. Exceed rate limits without backoff
4. Engage in wash trading or spoofing
5. Provide false information to Kalshi
6. Circumvent position limits or controls

---

**Content was rephrased for compliance with licensing restrictions. All information sourced from official Kalshi and CFTC documents.**

Last Updated: May 2026
