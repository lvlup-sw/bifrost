# Levelup Software Enterprise License

Copyright (c) 2025-2026 Levelup Software. All rights reserved.

This Levelup Software Enterprise License (the "Agreement") governs the source code, object code, user interfaces, and packages located under the `/enterprise` directory of the Bifrost repository, including `LevelUp.Bifrost.Inspector` and all `LevelUp.Bifrost.Enterprise.*` modules (collectively, the "Enterprise Software").

Core runtime packages under `/src` are governed by [LICENSE.md](LICENSE.md) (Business Source License 1.1). Wire contracts and client packages are governed by [LICENSE-APACHE.md](LICENSE-APACHE.md) (Apache License, Version 2.0).

## 1. Free Development, Testing, and CI Grant

Subject to the Restrictions in Section 3, Levelup Software grants you a non-exclusive, worldwide, royalty-free, non-transferable license to install, run, and inspect the Enterprise Software solely for:

1. **Local workstation development**, including running in the ASP.NET Core `Development` environment or inside a local `.NET Aspire` AppHost session;
2. **Automated testing and continuous integration (CI)** pipelines; and
3. **Time-bounded non-production evaluation** in isolated developer sandboxes that do not process live production workloads or serve shared operational teams.

## 2. Production Hosting Requires an Enterprise Subscription

Deploying, hosting, or operating the Enterprise Software in any shared, staging, pre-production, or production environment—including any multi-user operational dashboard, internal platform portal, or deployed inspection endpoint—requires an active written **Levelup Software Enterprise Subscription** covering your organization.

## 3. Operational Continuity Guarantee (Zero Runtime Interruption)

Compliance with this Agreement is enforced contractually rather than through destructive runtime kill switches:

- The Enterprise Software never phones home to external license servers during job dispatch or workflow execution.
- Absence or expiration of an Enterprise Subscription never halts, throttles, or corrupts jobs, schedules, durable sagas, or PostgreSQL state managed by the Bifrost core runtime.

## 4. Restrictions

Except as expressly authorized in a written Enterprise Subscription agreement with Levelup Software, you may not:

1. Host, sublicense, resell, or offer the Enterprise Software (or any derivative work) to third parties as a managed service, SaaS product, or commercial observability offering;
2. Redistribute modified or unmodified copies of the Enterprise Software as a standalone package, SDK, or container image outside your organization;
3. Remove, obscure, or alter any copyright, license, or trademark notices in the Enterprise Software; or
4. Bypass or remove environment notices or subscription configuration surfaces in the Enterprise Software.

## 5. Intellectual Property and Trademarks

The Enterprise Software is licensed, not sold. Levelup Software retains all right, title, and interest in and to the Enterprise Software and all associated intellectual property rights. No rights are granted in any Levelup Software trademarks or logos; see [TRADEMARKS.md](TRADEMARKS.md).

## 6. Term and Termination

Your rights under Section 1 terminate automatically if you breach any term of this Agreement. Upon termination, you must cease all unauthorized use of the Enterprise Software and remove deployed instances that lack a valid Enterprise Subscription.

## 7. Disclaimer of Warranty and Limitation of Liability

TO THE MAXIMUM EXTENT PERMITTED BY APPLICABLE LAW, THE ENTERPRISE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE, TITLE, AND NON-INFRINGEMENT. IN NO EVENT SHALL LEVELUP SOFTWARE BE LIABLE FOR ANY INDIRECT, INCIDENTAL, SPECIAL, CONSEQUENTIAL, OR EXEMPLARY DAMAGES ARISING OUT OF OR RELATING TO THE USE OR INABILITY TO USE THE ENTERPRISE SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGES.
