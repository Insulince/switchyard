# switchyard

Split your hashrate across as many DATUM pools as you like, in whatever ratio
you like, on the network's own clock, including a solo gateway.

Fixed tracks, rolling stock, routed between them on a schedule.

> **Read this first: switchyard is not a replacement for DATUM gateway and
> needs a DATUM gateway running per pool.** One Bitcoin node serves all of
> them, but each pool gets its own gateway process, permanently connected
> to it. Three pools means three gateways.

![The switchyard dashboard](docs/dashboard.png)

*Four rigs across a solo gateway and three pools, on a 40/35/15/10 split, 57
rotations in. Against targets of 6.95, 6.08, 2.61 and 1.74 TH/s they received
7.11, 5.90, 2.41 and 1.95, every one within a third of a standard deviation.*

The pools above are real, run by people who did the work of standing up a
DATUM-compatible pool. Named here for attribution, but note that switchyard
neither knows nor cares which pools you use.

- **RIPTIDE** — <https://tides.maveth.ca>
- **OmegaPool** — <https://pool.iohzrd.tech>
- **Lazarus Pool** — <https://pool.awokenlazarus.xyz>

**[The problem](#the-problem)** · **[How it works](#how-it-works)** ·
**[What it costs](#what-this-costs-you)** · **[What you need](#what-you-need)** ·
**[Gateway requirement](#one-requirement-on-your-gateways)** ·
**[Solo gateway](#solo-gateway)** · **[Custom split](#custom-split)** ·
**[Stratum V2](#stratum-v2)** ·
**[Running it](#running-it)** · **[Configuring it](#configuring-it)** ·
**[Behaviour worth knowing](#behaviour-worth-knowing)** ·
**[Rented hashrate](#rented-hashrate)** ·
**[Is it trustworthy?](#switchyard-is-a-man-in-the-middle)** ·
**[Is this hash-hopping?](#this-is-not-a-hash-hopping-tool)**

---

## The problem

A rig speaks stratum to one endpoint at a time, and an ASIC cannot split its
hashrate — one job, one coinbase, one pool. There is no fan-out.

What you *can* do is time-slice. Mine pool A for a while, then B, then C, and
over any horizon that matters you have contributed proportionally to each.
Expected earnings are unchanged; only variance moves.

```
rig1 ──▶ :23401 ─┐                  ┌─▶ gw-a :23336 ──▶ pool A
                 ├── switchyard ────┤   gw-b :23337 ──▶ pool B
rig2 ──▶ :23402 ─┘                  └─▶ gw-c :23338 ──▶ pool C
```

switchyard never talks to a pool. It sits between your rigs and your local
DATUM gateways, each holding its own permanent session with its Prime.
Rotating a rig disturbs no pool relationship.

Any number of rigs, any number of pools. A balance scheduler steers each pool's
long-run share of work toward its target — an even split by default, or an
uneven one you set per pool. At any given moment some pools may carry several
rigs while others are dark, whatever the counts; it is the long run that holds.

---

## How it works

**One gateway per pool, one listener per rig.** Gateways are never repointed
— each stays welded to its pool for life (see [What you need](#what-you-need)).
Rigs are the only thing that moves.

**The schedule.** A *balance scheduler* places the rigs on each rotation. For each
rig it tracks how much of that rig's time each pool has had, and sends the rig to
the pool furthest behind its target share of that time, with a small preference
for pools no other rig is on when the choice is close. A rig holding the split
with its own time holds it with its hashrate too, whatever size it is. The opening
arrangement is randomised but balanced, so no pool is systematically favoured.
Over many rotations each pool converges to its target regardless of block-timing
variance (see [Custom split](#custom-split) for setting those targets).

A rig cannot be divided, so with one rig doing most of the hashing the shares
swing widely at first and take longer to smooth out, typically about a day of
blocks. One real fleet, a 15 TH/s rig and three under 1 TH/s on a 40/35/15/10
split, had its worst pool 1.3 points off target after 58 rotations.

**The clock is new blocks**, detected from the `prevhash` in `mining.notify` on
the upstream sessions. This costs nothing — every gateway already pushes a
fresh job on every block, so there is no `blocknotify` wiring and no node
restart. Block intervals are exponential, so slots vary widely; that averages
out. Two limits shape the rest. A block that arrives inside `minDwellSeconds`
gets no rotation of its own, so a burst of fast blocks doesn't spend more time
reconnecting than hashing, and if no block arrives within `maxDwellSeconds`
switchyard rotates anyway. Over one eight-hour run, 50 of 59 rotations came from
blocks and 9 from the ceiling, and 8 of 58 blocks fell inside the floor.

**The upstream mesh is always on.** Every rig holds a session to *every*
gateway permanently — a full `R × P` mesh — regardless of assignment. That is
the whole trick: DATUM keeps vardiff state on the stratum client object, tied
to the TCP connection and **not** keyed by worker name. A gateway dialled only
while a rig points at it would reset difficulty to the floor and re-climb on
every rotation. With the mesh held open, only the rig-facing connection cycles.

The mesh shortens the re-climb rather than removing it. DATUM lowers a session's
difficulty when no shares are coming in, so a session left idle for several
minutes has drifted down by the time a rig returns. A large rig then climbs back
in about half a minute. Each share is counted at the difficulty it was sent at,
so the extra low-difficulty shares don't skew the split.

**The rig still has to reconnect.** `extranonce1` is assigned per-session at
`mining.subscribe`, folded into the coinbase and therefore the merkle root. A
share mined under one gateway's extranonce1 is a *different share* and cannot
be re-addressed — a proxy cannot remap it, the hash would be wrong. So a rig
session is bound to one gateway for its lifetime, and rotation means ending it.
`mining.set_extranonce` would avoid the drop but depends on firmware support
that varies. Every rotation reconnects every rig, including one the scheduler
sends back to the pool it was already on. A rig on [Stratum V2](#stratum-v2) is
no different: the channel's `extranonce_prefix` plays the part of
`extranonce1`, so an SV2 rig reconnects on every rotation too.

---

## What this costs you

Rotating is not free, and the cost is hashrate.

A rotation ends the rig's session. From the moment the socket closes until the
miner's firmware has reconnected, resubscribed and taken a job, the hardware is
hashing nothing that counts. That gap belongs to the firmware; switchyard
cannot hurry it.

```
cost = reconnect gap / average dwell
```

A three-second reconnect is **0.5%** on ten-minute slots and **1.7%** on
three-minute slots. The gap is fixed; the slot is not. So the cost is set less
by your hardware than by how often you rotate — and rotation fires on blocks,
which you do not control. `minDwellSeconds` is the one lever you have.

Reconnect time varies by firmware — well under a second for some miners, ten
seconds for others, and you cannot know yours from a datasheet. So switchyard
measures it:
the **Rotation cost** card reports observed average and worst reconnect, and
the share of rig-time lost to them. Only gaps switchyard itself caused are
counted; gaps over a minute are excluded rather than averaged in.

**A second, smaller cost: your reject rate will rise slightly.** A rotation
changes the job and `extranonce1` under a running ASIC, so work already in the
pipeline is stale by the time it is submitted. In practice this is roughly one
share per rig every couple of dozen rotations — enough to move a reject rate from
around 0.1% to a few tenths of a percent. Worth knowing only so the change
doesn't look like a fault.

**Is it worth it?** Expected earnings from splitting equal those from picking
one pool and staying, minus this cost. Meaning this will strictly cost you in
overall hash rate. That's not the point, though, the value of switchyard is in
its ability to support multiple pools to further decentralize the network.
If you feel that is worth more than roughly one percent of your hash rate, then
run switchyard.

---

## What you need

**One DATUM gateway per pool, all sharing one node.** This is the biggest
requirement, and it is more infrastructure than switchyard itself.

```
                    ┌─▶ gateway A ──▶ pool A
rigs ─▶ switchyard ─┼─▶ gateway B ──▶ pool B      every gateway reads from
                    └─▶ gateway C ──▶ pool C      the same bitcoin node
```

A gateway's pool identity is fixed at startup — `pool_host`, `pool_port`,
`pool_pubkey` in its config, plus the payout script and coinbase tag its
Prime pushes down once connected. Repointing a gateway means restarting it,
and a restart shows the pool a real disconnect. So switchyard does not repoint
gateways. It runs one per pool, holds a session to each permanently, and moves
rigs between them; only the rig-facing connection ever cycles. That is what
makes a rotation invisible to the pools, and it is why the requirement to run
a separate gateway process for each pool is non-negotiable.

The gateways are ordinary, unmodified DATUM. They only differ in which pool
they talk to. All of them use the same node.

| You have        | You need                                             |
|-----------------|------------------------------------------------------|
| 3 pools, 2 rigs | 3 gateways, 1 switchyard, 2 listener ports           |
| 5 pools, 1 rig  | 5 gateways, 1 switchyard, 1 listener port            |
| 1 pool, 1 rig   | switchyard not needed — point the rig at the gateway |

**How hard this is depends entirely on how you run things.** Under Docker or
compose it is a few copied lines per pool — see
[examples/docker-compose.yml](examples/docker-compose.yml). On bare metal it is
one config file and one process per pool — see
[Several gateways on one machine](#several-gateways-on-one-machine). On
StartOS or Umbrel, which are built around one instance of each app, it means
sideloading extra gateways; it can be done, but it is outside what these docs
cover.

**One miner per port.** That is the recommended setup and the one every
other part of these docs assumes. On a port with a single miner, switchyard
forwards your worker name, your difficulty and your shares byte for byte,
with one exception you should know about: **one byte of the gateway's
extranonce is reserved on every port**, so your miner is handed a 7-byte
extranonce2 rather than the gateway's 8, and switchyard restores the byte on
each share before it reaches the gateway. That is 2^56 coinbase variants per
job -- no hardware comes near it -- and it is what makes a second miner
possible later without disturbing the first. Nothing else is rewritten.

**A port can hold more than one miner, and then switchyard does things on
your behalf.** Whatever is on a port is one rig to switchyard -- one gateway
session, one difficulty, one share of the rotation -- which is what makes a
rented fleet or a rack of small machines behave as a single unit. To make
several miners fit in one gateway session, switchyard has to intervene, and
you should know exactly how:

- **Extranonce is sliced.** The gateway hands the port one extranonce. Each
  miner is given that extranonce plus one extra byte of its own, and one byte
  less of extranonce2 to search, so no two miners on a port can ever produce
  the same work. Switchyard puts the byte back on every share before it
  reaches the gateway. Up to 256 miners per port; a gateway that leaves no
  byte to spare holds one miner per port and refuses a second.
- **One worker name goes upstream.** The first miner to authorise on a port
  sets the name the gateway sees. Every miner that joins after is recorded as
  a member of that port and is shown on the dashboard by its own name, but
  the gateway and the pool see one worker. Pool-side hashrate and share
  counts are the port's, not each machine's.
- **Members are remembered.** After a rotation every miner on the port
  reconnects, and whichever is first back is momentarily alone. Because it is
  on the port's roster the identity does not change. A name never seen on the
  port before, arriving on an empty port, is treated as a rename and does
  update the identity -- which is how a lone miner you have renamed is still
  honoured.
- **Nothing is ever evicted.** Not by a new subscriber, not by a reconnect
  with the same name. A dead socket is reaped by TCP keepalive or by the next
  rotation. Behind a Docker published port every miner shares one source
  address, and rented hashrate shares one worker name, so any "this must be
  a reconnect" guess would eventually close a live miner.

If you do not need miners moved together, give each its own port and none of
the above applies to you.

Also **`pool_pass_full_users: false`** on every gateway. **DATUM's default is
`true`**, and its example config ships with `true`, so this is a change you
have to make — and the failure when it is wrong is silent and total. See
[One requirement on your gateways](#one-requirement-on-your-gateways).

---

## One requirement on your gateways

Set **`pool_pass_full_users: false`** on every gateway. DATUM defaults this to
`true` (`datum_conf.c`, `.default_bool = true`) and its example config ships
with `true`, so a gateway you have not deliberately changed has it wrong.

With it false, the gateway pays its own configured `pool_address` and forwards
only the worker label — so the username switchyard passes through is just a
name, and switchyard needs nothing from you but a port.

With it **true**, the gateway forwards the whole username and the pool credits
whatever precedes the first dot, which means every username must be a payout
address for *that* pool. If you use a different address per pool, one miner
sending one username cannot satisfy all of them. If you use the same address
everywhere it would work — but it buys nothing, because with the flag false
each gateway already pays the address in its own config.

As a matter of policy, switchyard will not paper over this by editing
addresses on your behalf. It is your job to ensure the pool sees your proper
payout address.

**Switchyard cannot check this for you** — the setting lives behind the
gateway's admin password, and switchyard has no credentials and wants none.
What it can do is show you the consequences, those being rejected shares,
which is why a pool's status port is a required field.

**The failure is otherwise invisible.** Measured on a live gateway with
`pool_pass_full_users: true` and a worker name that is not an address:

```
Local Shares Accepted:  9      <- the gateway took every share
Local Shares Rejected:  0
Pool Shares Accepted:   0      <- the pool took none of them
Pool Shares Rejected:   9
Status:                 Connected and Ready
```

Every share lost. Switchyard reported 9 accepted, 0 rejected; the gateway
reported itself ready; the miner showed full hashrate. The only place the loss
appeared was the gateway's own status page — which is why switchyard reads it.
Setting the flag back to false restored acceptance on the first share.

---

## DATUM only, and it checks

switchyard is for sovereign miners: every upstream is a DATUM gateway building
block templates from **your own node**. It will not route hashrate to a pool
that builds the templates for you, or to any other stratum endpoint that lets
you mine without running a node.

This is enforced, and it is all-or-nothing:

- **Before anything starts**, every configured gateway must identify itself as
  DATUM on its status page. Until all of them have, nothing runs: no upstream
  sessions and no rig ports. A gateway that is still starting up is waited
  for, and the dashboard says which one.
- **One entry that answers as something else stops the whole setup**, not just
  that entry. switchyard refuses to run until the entry is removed from the
  config. The same applies if a gateway's status page later starts answering
  as something other than DATUM.
- **DATUM gateways that are not currently pooled still pass.** That covers a
  gateway whose Prime connection dropped and one deliberately mining solo.
  Both build from your own node, which is the point.

Run a node.

---

## Solo gateway

One gateway in the rotation can be a **solo** one: a DATUM gateway configured
with no pool. The scheduler treats it like any pool. While a rig is on it, that
rig is mining solo from your own node, and a block it finds is yours whole.

Time on solo pays nothing until you find a block. Odds aside, that is the trade:
a pool pays you steadily for the same work, and solo pays all at once or never.

The gateway's own config needs three things a pooled one does not:

| Setting | Value | Why |
|---|---|---|
| `datum.pool_host` | `""` | No pool. Its status page then shows `Pool Host: N/A`, which is how switchyard confirms the gateway is solo. |
| `datum.pooled_mining_only` | `false` | With it true, a gateway with no pool refuses to work at all: its page says `Not Ready` and no rig on it mines. |
| `stratum.vardiff_min` | e.g. `4096` | A pooled gateway starts rigs at the pool's minimum difficulty, so this setting rarely matters there. A solo gateway has no pool minimum, so it starts every rig **here**. Left at `1`, a large rig floods it with shares and DATUM ramps the difficulty by orders of magnitude within a minute. Start it near where your pooled gateways settle. |

`mining.pool_address` is where a found block pays, so set it to your own
address. Give it its own coinbase tag, as with any gateway.

Add it with **Add solo gateway** in **Configure**, or in `config.json`:

    { "solo": true, "host": "gw-solo", "port": 23339, "statusPort": 7157, "protocol": "sv1" }

It has no name, because there is no pool to name. The dashboard calls it
**solo**, and in place of a pool card it draws **Network** with your odds of a
block at the hashrate it has averaged, using the network difficulty from the
gateway's own page.

**One solo gateway is supported**, and it takes a share of the rotation like any
other pool. By default every pool — solo included — gets an equal share; a
[custom split](#custom-split) lets you weight them, which is most useful right
here, since how much hashrate to spend on solo is a matter of taste rather than
economics. If this solo gateway turns out to be pointed at a pool,
or conversely if a pooled gateway turns out to be mining solo, the corresponding
cards simply say so with a warning, and mining continues anyway as configured,
uninterrupted.

---

## Custom split

By default the rotation is **even**: every pool, and the solo gateway if you have
one, gets the same share of your hashrate over time. That is the right default
for pool-vs-pool, where an even split is the economically neutral choice.

When you want an uneven split — most often to set how much hashrate rides on
solo against your risk appetite — the **Configure** window has a split editor,
always shown: one bar that is always 100% by construction, where you drag a
handle or type a percent for each pool and lock any you want to hold fixed.
Adjusting one pool rescales the other **unlocked** pools in place, keeping their
ratio to each other — so you can shift one share without disturbing the balance
among the rest, and a lock lets you pin the pools you want held while you do.
Shares carry two decimals and must total 100; the editor guarantees that, so you
never see an invalid state.

![The hashrate-split editor: the solo gateway weighted to 40%, with RIPTIDE at 25%, omegapool.tech at 20% and Lazarus at 15%](docs/hashrate-splitting.png)

Above, solo is weighted to 40% and the three pools split the rest — the most
common reason to reach for an uneven split, since how much hashrate to gamble on
solo is a matter of taste. Each pool has a drag handle on the bar, a lock to
hold it fixed while you move the others, and a box to type an exact percent;
**Equalize** resets whatever is unlocked to an even share.

Each gateway card in the Flow diagram shows its configured share at its top
right, so you can see the split you asked for without opening **Configure**;
clicking the percentage opens it.

A pool set to 0% gets no rigs at all, not even as a fallback. If every gateway
with a share above 0% is down, rigs wait for one to return rather than mining on
the 0% pool.

The shares are stored per pool in `config.json` as a `share` percentage carried
to two decimals. They are **all-or-nothing**: either every pool sets a `share` and
they sum to 100, or none do and the split is even. A hand-edited file that sets
some and not others, or whose shares do not total 100, is refused at startup with
a named error rather than guessed at — the same posture as every other ambiguous
setting here. **Configure** always writes the split out, even an even one, so if
you add a pool by hand to a file it has saved, give that pool a `share` too.

### Checking the split is holding

The dashboard's **Share of work vs target** section answers two questions side by
side, and the **Chart** button shows either one alone:

- **Overall** puts every pool on one fixed scale, from zero to your total
  hashrate, so you can see where the work is going and compare pools.
- **On target** zooms each pool to its own range, labelled in standard deviations
  (σ). Each bar grows from the target, so its length is the miss. A σ is worth a
  different rate on every row, so lengths cannot be compared between pools.

The green, amber and red zones show how far a pool could drift if each dwell
landed on a pool at random, weighted by its target. The scheduler does better than
random, because it corrects each overshoot on later rotations, so a healthy pool
sits well inside the green and keeps moving deeper in. On the eight-hour run above,
±1σ reached 6.55 points while the worst miss was 1.3.

So falling outside the band is real evidence of a problem, but sitting inside it
is not a measure of precision. For that, read the figures beside each bar. Very
small targets are the exception early on: one dwell can overshoot them enough to
read red for a while.

---

## Stratum V2

Switchyard speaks Stratum V1 and Stratum V2's Mining Protocol, on both sides:
to your miners and to your gateways. Each rig port and each pool picks its own
protocol, and any mix works. A rig on SV1 can mine to a gateway on SV2 and the
other way round; switchyard translates. Nothing else about switchyard changes
with the protocol: the schedule, the mesh, the split, and the reconnect on every
rotation are the same.

**What SV2 changes is the wire.**

- **Smaller.** SV2 sends fixed binary frames where SV1 sends JSON text: about
  half the bytes for the same work.
- **Private.** Every SV2 connection is encrypted (a Noise handshake), so jobs,
  shares and worker names are not readable on the wire.
- **Authenticated.** Each SV2 server proves its identity with a key the client
  has pinned. A connection that reaches the wrong server fails its handshake
  instead of quietly mining there.

None of this changes what gets mined or who gets paid: DATUM still builds every
template, and SV2 here is only the Mining Protocol, without Job Declaration or
Template Distribution. On a network you run yourself, between machines you run
yourself, the gains are modest. The reason to move anyway is timing. SHA256d
mining has had SV2 for years and is still mostly on SV1, because the installed
base made switching hard. XBT's hardware is young enough to start on the better
wire instead.

### Two hops, chosen separately

```
            rig hop                       gateway hop
 miner ──────────────────▶ switchyard ──────────────────▶ gateway
        rigs[].protocol                  pools[].protocol
```

| Hop | What it needs | What changes on your miners |
|---|---|---|
| **Gateway hop** | A gateway built with SV2 (see [Getting an SV2 gateway](#getting-an-sv2-gateway)) and its public key in switchyard's config | Nothing. They stay on SV1 if they are on SV1. |
| **Rig hop** | A miner that speaks SV2: native firmware, or a translator running on the miner itself | The miner points at switchyard over SV2 |

The gateway hop is the easy one, since it touches no mining hardware, so start
there. The rig hop is for miners that already speak SV2, or for operators
willing to run the translator on the box (see
[SV2 on an SV1 miner](#sv2-on-an-sv1-miner)).

### Keys: one per hop, never the same one

An SV2 client pins the *public* key of the server it connects to. There are two
servers on the path, so there are two keys, and each hop pins its own.

- **Gateway hop: switchyard pins the gateway's key.** The gateway holds its own
  `authority_secret_key` and logs the matching public key when it starts
  (`Stratum V2 authority public key (configure this on miners): …`). Put that
  public key in the pool's `authorityKey`. In **Configure**, **Verify** does a
  real handshake with the gateway against the key you entered, and only the
  gateway's actual key passes it.
- **Rig hop: your miner pins switchyard's key.** For an SV2 rig, switchyard is
  the server, so it has its own identity on that port: the rig's
  `authoritySecret`. **Configure** generates one and shows its public key on
  the rig, with a copy button. That is the key the miner pins. **Not** the
  gateway's: the miner's connection ends at switchyard, and switchyard opens
  its own to the gateway.

Every SV2 rig port has its own secret, and the file holding them is written
readable by its owner only. The dashboard shows only the public halves; a secret
generated in **Configure** goes straight into `config.json` and never reaches
the browser.

### Getting an SV2 gateway

Stock DATUM Gateway speaks SV1 only. The SV2 Mining Protocol for XBT is proposed
upstream in [CONVOY DATUM Gateway PR #60](https://github.com/CONVOYMining/datum_gateway/pull/60),
and lives on [the `sv2` branch of this author's gateway fork](https://github.com/Insulince/datum_gateway/tree/sv2)
until it lands. It is compiled out by default and off until a port is configured.
The branch's README covers building it (`-DENABLE_SV2=ON`, with libsecp256k1 0.4
or newer, or `docker build --build-arg ENABLE_SV2=ON`) and the `stratum_v2`
section that turns it on:

```json
"stratum_v2": {
    "listen_port": 23336,
    "authority_secret_key": "64 hex characters"
}
```

Generate the secret with `openssl rand -hex 32` and keep it as private as the
RPC password. Then point the pool's `port` in switchyard at the gateway's SV2
`listen_port`, set `"protocol": "sv2"`, and add its `authorityKey`.

Everything in [One requirement on your gateways](#one-requirement-on-your-gateways)
and [DATUM only, and it checks](#datum-only-and-it-checks) applies to an SV2
gateway unchanged. Both checks read the gateway's status page, whatever the
miners speak.

### SV2 on an SV1 miner

Most XBT miners today ship SV1 firmware. The
[datum-sv2-toolkit](https://github.com/Insulince/datum-sv2-toolkit) has an
on-miner [translator](https://github.com/Insulince/datum-sv2-toolkit/tree/master/sv2translator):
the stock miner talks SV1 to it over the box's own loopback, and only SV2 leaves
the box. It needs a root shell on the miner, so it is for operators comfortable
doing that. [`minerctl`](https://github.com/Insulince/datum-sv2-toolkit/tree/master/minerctl)
can install it on the Goldshell HS boxes it has been tried on; it is more a
record of how to do it than a tool that will do it for you, and other hardware
takes manual work.

One SV2 detail for ports holding several miners: an SV2 miner that asks for the
whole extranonce (a `min_extranonce_size` of 8) is given it. That miner then has
the port to itself, since there is no byte left to give a second one.

---

## Running it

A single static binary, no dependencies.

### Docker

```yaml
services:
  switchyard:
    image: ghcr.io/insulince/switchyard:latest
    restart: unless-stopped
    volumes:
      - ./switchyard:/config          # the directory, not the file
    ports:
      - "7160:7160"                   # dashboard
      - "23401-23402:23401-23402"     # one per rig
    networks: [mining]                # must reach your gateways
```

Two things catch people:

- **Publish a port per rig.** Switchyard suggests ports from 23401 upwards and
  you can change them; an unpublished port is a rig that cannot connect.
- **`127.0.0.1` inside a container means the container.** If your gateways are
  containers, share a network and use their names as the pool `host`. If they
  run on the host, use the host's LAN address.

Then open `http://<host>:7160/` and add pools and rigs from the setup screen.
No config file to write by hand.

**The whole stack, gateways included**, is in
[examples/docker-compose.yml](examples/docker-compose.yml): three gateways
against one node, plus switchyard. Each gateway is the same service block with
a different config file. Adding a pool is copying one block and one file.

### Binary

Download from [Releases](https://github.com/Insulince/switchyard/releases):

```
sha256sum -c SHA256SUMS --ignore-missing
chmod +x switchyard-linux-amd64
./switchyard-linux-amd64 -config config.json
```

A missing config is a fresh install, not an error — switchyard starts empty and
serves the setup screen.

### From source

**Go 1.26 or newer, and nothing else.** No third-party dependencies, so there
is no `go.sum` and no module download. No code generation, no build step for
the dashboard — `index.html` is pulled into the binary by `go:embed` at compile
time. There is no Makefile to read and no toolchain to install beyond Go.

```
git clone https://github.com/Insulince/switchyard
cd switchyard
go build -o switchyard .
./switchyard -config config.json
```

That is the whole process. What you get is one static binary with the
dashboard inside it; copy it anywhere and it runs.

**Installing it.** There is no installer and nothing to register — copy the
binary somewhere on your `PATH` and run it. Whatever you run it under, one
thing is easy to get wrong: the user it runs as needs **write** access to the
config *directory*, not just the config file, because saving from the dashboard
writes a new file and renames it over the old one.

### Several gateways on one machine

Without containers, the gateway-per-pool requirement means N copies of
`datum_gateway` on one host. They all use the same node; only ports and the
pool section differ. Start from
[examples/datum-gateway.json](examples/datum-gateway.json) and make one file
per pool:

| Key                          | Per pool                                     |
|------------------------------|----------------------------------------------|
| `stratum.listen_port`        | Distinct — 23336, 23337, 23338 …             |
| `api.listen_port`            | Distinct — 7154, 7155, 7156 … (not `0`; switchyard reads it) |
| `datum.pool_host` / `pool_port` / `pool_pubkey` | That pool's values            |
| `mining.pool_address`        | Your payout address for that pool            |
| `datum.pool_pass_full_users` | `false`, every file                          |
| `bitcoind.*`                 | Identical — one node                         |

```
datum_gateway -c pool-a.json &
datum_gateway -c pool-b.json &
datum_gateway -c pool-c.json &
```

Keep them running however you keep your node running. Then point switchyard
at `127.0.0.1` with each gateway's stratum port and API port.

**Working on it.** `just check` runs what CI runs — gofmt, a syntax check of
the embedded dashboard, `go vet`, and the tests under the race detector. The
dashboard has no build step, so editing `index.html` and rebuilding is the
entire front-end workflow. See [Contributing](#contributing).

---

## Configuring it

The dashboard writes `config.json` and the process rebuilds from it, so the UI
and hand-editing are equivalent. Unknown keys are rejected at startup, so a
typo fails loudly instead of being ignored.

```json
{
  "configVersion": 1,
  "pools": [
    { "name": "Pool A", "host": "gw-a", "port": 23336, "statusPort": 7154, "protocol": "sv1" }
  ],
  "rigs": [
    { "port": 23401, "protocol": "sv1" }
  ]
}
```

| Field | Default | What it is |
|---|---|---|
| `configVersion` | — | The format the file is written in, currently `1`. See [Upgrading from before 1.0](#upgrading-from-before-10). |
| `dashboardPort` | `7160` | The dashboard's port. |
| `dashboardHost` | `""` (every interface) | Where the dashboard listens. Set `127.0.0.1` to keep it off the LAN — see the security note below before exposing it. |
| `pools[].name` | — | A label for the dashboard. **Configure** reads it from the gateway's coinbase tag. Optional — an unnamed pool is labelled by its address. Not allowed on a solo entry, and `solo` is reserved. |
| `pools[].host` | `127.0.0.1` | The gateway's address — container name, hostname or IP. |
| `pools[].port` | — | The gateway's **stratum** port (DATUM default `23334`). |
| `pools[].statusPort` | — | The gateway's **status page** port (`7152` in DATUM's example config; the default is `0`, disabled, so make sure it is set). Required — it is how switchyard shows what the pool actually accepted. |
| `pools[].protocol` | — | `sv1` or `sv2`: how switchyard talks to this gateway. Required; there is no default. |
| `pools[].authorityKey` | — | The gateway's SV2 authority public key, as the gateway prints it. Required for `sv2`, refused for `sv1`. It is how switchyard knows it is talking to your gateway. |
| `pools[].solo` | `false` | Marks the [solo gateway](#solo-gateway). One at most. |
| `pools[].share` | — | This pool's target percentage, 0 to 100. Set on every pool or none; see [Custom split](#custom-split). |
| `rigs[].port` | — | This rig's port, on every interface. **Configure** suggests the next free one from 23401 up. |
| `rigs[].protocol` | — | `sv1` or `sv2`: how the miner on this port talks to switchyard. Required; there is no default. |
| `rigs[].authoritySecret` | — | switchyard's own SV2 identity on this port, a 32-byte hex secret whose public half the miner pins. Required for `sv2`, refused for `sv1`. **Configure** generates one; the file is written readable by its owner only. |
| `minDwellSeconds` | `60` | Floor on a rotation slot, so fast blocks don't spend more time reconnecting than hashing. |
| `maxDwellSeconds` | `900` | Ceiling: if no block has arrived by then, rotate anyway. |
| `dashboardPollSeconds` | `0.5` | Dashboard refresh. Floor `0.5`. |
| `gatewayPollSeconds` | `5` | How often gateway status pages are read. Floor `5`. While a dashboard has the **shares** flow mode open, they are also read four times a second, for as long as it stays open. |
| `dialTimeoutSeconds` | `10` | Upstream connect timeout. |

### Upgrading from before 1.0

A file with no `configVersion` was written for an earlier switchyard. On
startup switchyard converts it to the 1.0 format, keeps the original beside it
as `config.json.pre-v1-<time>.bak`, and logs every change it made; the
dashboard shows the same list until you dismiss it. What changes:

- `statusListen` becomes `dashboardPort`, plus `dashboardHost` when it named
  one address.
- `pollSeconds` becomes `dashboardPollSeconds`.
- Each rig's `listen` becomes `port`.
- Every pool and rig gets `"protocol": "sv1"`, the only protocol before 1.0.
- `versionRollingMask` is removed. Version rolling is not supported.

It refuses to start, changing nothing, on the two old settings it cannot carry
over — a `versionRollingMask` that is not empty, and a rig listening on one
address rather than all of them — and on a file that mixes old keys with new
ones, which is a half-edited file rather than either format. If the backup cannot be written, the file is
left as it was and switchyard runs on the converted copy in memory, saying so;
**Configure → Save and apply** then writes the new format.

Pools and rigs are drawn in the order they appear in the file. To change it, drag
a card's handle in **Configure**, or focus the handle and use the arrow keys.

### Where it lives

No search path: switchyard reads exactly the file you name with `-config`,
defaulting to `config.json` in the working directory.

| Running as | Put it at |
|---|---|
| Docker | `/config/config.json` (mount the **directory**) |
| By hand | `./config.json` |

- **Switchyard rewrites the file.** Hand-added comments won't survive a save
  from the dashboard.
- **It is the only way in.** Nothing changes the running system without going
  through `config.json`, so backing up that one file backs up your setup.
- **Mount the directory under Docker, not the file.** Saves are written to a
  temp file and renamed, which is what makes them atomic. A rename can't cross
  a bind-mounted *file*, so switchyard falls back to rewriting in place.

---

## Behaviour worth knowing

- **Worker names are forwarded, not rewritten.** Whatever your rig sends on
  `mining.authorize` reaches the gateway. There is no payout address in
  switchyard's config and no field that could mangle one.
- **Binding is deferred until `mining.subscribe`.** Miners open a second,
  silent TCP connection alongside the real one. Binding at accept time let that
  probe attach upstream and evict the hashing session — a rig that reconnected
  every three seconds and never hashed. A connection that never subscribes is
  not a miner.
- **A dead gateway does not idle a rig.** If the scheduled pool isn't ready the
  rig binds to any ready gateway and logs it. Earning on the wrong pool for one
  slot beats not earning. The exception is a pool set to 0%, which never takes a
  rig, not even as a fallback.
- **An outage is not repaid.** The scheduler credits each dwell to the pool the rig
  was scheduled on, whether or not it got there. A pool that was down, or a rig
  that was off, does not get extra time afterwards. The share chart shows any
  shortfall.
- **The balance lives in memory.** A restart or a save from **Configure** starts it
  over. **Reset stats** clears the figures on the dashboard but leaves the
  scheduler's balance alone.
- **The dark slot is real.** Pools that flag idle workers on share submission
  will see a gap on their dashboard; connection liveness doesn't help, because
  the discriminator is shares. The smaller a pool's share, the longer those gaps:
  a 10% pool in a four-rig fleet had no rig on 58% of rotations in one real run,
  for up to 33 minutes at a stretch.

---

## Rented hashrate

Renting hashrate *in* -- from MiningRigRentals or anywhere that lets you
supply a stratum endpoint -- is the case fan-in exists for. You give the
renter one `stratum+tcp://host:port` and you do not know, and cannot control,
how many machines will connect to it. Point that endpoint at one switchyard
port and the rental is one virtual rig, rotated across your pools like any
other. Before you do, know these things:

- **One port per rental.** The renter's fleet shares a port; it is scheduled,
  bound and rotated as one unit. Do not mix your own machines onto it.
  Everything in [What you need](#what-you-need) about multi-miner ports
  applies: extranonce is sliced, nothing is evicted, and the gateway sees one
  worker.
- **The worker name upstream is whatever the renter sends first.** Rental
  platforms typically send a name of their own choosing, and the first
  connection sets the port's identity for the whole rental. Because
  `pool_pass_full_users` is false on your gateways, that name is a label only;
  the gateway pays the address in *its* config, so who the renter claims to be
  cannot redirect the payout. Do check your pool dashboards for that label
  rather than your own, so you are not alarmed when it appears.
- **Rotation costs the renter's machines a reconnect too.** Every rotation, the
  whole fleet is dropped and reconnects. Firmware you have never seen decides
  how long that takes; the **Rotation cost** card measures it, and it is a
  larger fraction of a short rental than of a long one. Raise
  `minDwellSeconds` if the measured cost is not worth it.
- **Rental platforms watch for the endpoint going away.** A rig that finds
  your endpoint unreachable for long enough is treated as an outage on your
  side, which can cancel the rental and refund the renter. A switchyard
  restart or a config reload drops every miner briefly; a gateway falling
  over drops the port until switchyard rebinds it elsewhere. Neither is long,
  but do not schedule maintenance on top of a paid rental.
- **You cannot see the rented machines individually.** The dashboard lists
  them by the names they authorise with, but hashrate, difficulty and share
  counts are the port's. Per-machine accounting is the platform's job, not
  switchyard's.
- **Up to 256 connections per port.** A larger fleet needs a second port and a
  second rental, or the renter's own proxy in front.

Renting *out* through switchyard is not a supported arrangement: the renter
chooses the pool, which is the one decision switchyard exists to take away.

---

## Switchyard is a man in the middle

It has to be. It terminates the stratum session from your miner, opens its own
to your gateways, and relays between them. That is not a side effect of the
design — it *is* the design, and it is the same shape you would build to steal
someone's hashrate.

So the honest starting position: **switchyard cannot prove it is not hostile.**
Nothing in this position can. What it can do is make the claim cheap to check,
and keep the authoritative evidence somewhere it cannot reach.

A hostile proxy here could relay a different job (nothing in stratum binds a
template to its source), substitute the username the pool credits, or skim a
slice of shares elsewhere.

**Against that:**

- **It forwards your identity rather than rewriting it.** Configure your miner
  exactly as you would to reach the gateway directly. A rig entry needs only a
  port — no name field, no payout address, and nowhere to set an override. On a
  port with several miners, where one name goes upstream for all of them, the
  dashboard shows both the name each miner sent and the name that went upstream.
  A substitution nobody can see is indistinguishable from one nobody agreed to.
- **SV2 does not change this.** Encryption and keys are per hop. Your SV2
  miner proves it reached *switchyard*, and switchyard proves it reached your
  gateway. Nothing proves to the miner what switchyard did in between, and no
  protocol could: a proxy reads the shares by definition. The checks below
  still apply, because they look at what your gateway and your pool recorded,
  not at the wire.
- **Every outbound connection is listed.** The dashboard's *Outbound
  connections* panel shows every socket switchyard holds to another machine.
  The complete set should be your gateways and nothing else. No telemetry, no
  update check, nothing resolving a hostname you didn't write down.

That panel is self-reported, so a hostile build could lie about it. Which is
why the next part matters.

### How to check, without reading the code

Ordered by how hard they are to fake. The last two cannot be faked at all.

**1. Ask the OS what is open.** Compare against the Outbound panel; they should
match exactly. The kernel is not asking switchyard what its sockets are.

```
ss -tp | grep switchyard          # Linux
netstat -ano | findstr <pid>      # Windows
lsof -i -P | grep switchyard      # macOS
```

**2. Make the hashrates agree in three places.** Your miner's reported rate,
switchyard's, and the sum of *Local Shares Accepted* on your gateways' status
pages. Skimming shows as a gap between what the hardware produced and what the
gateways received.

**3. Check the coinbase against the gateway's `/coinbaser` page.** DATUM builds
the template and publishes exactly what it built. If the job your rig was
handed didn't come from that gateway, it won't match. **Switchyard cannot alter
this page** — a different process serves it.

**4. Check your pool's dashboard.** Your worker, under your payout address,
doing the work you expect. This is authoritative precisely because it is
computed somewhere switchyard has no access to.

Checks 3 and 4 are the important ones: a hostile switchyard could substitute
values in passing, but **it cannot make DATUM or your pool cover for it
afterwards.** No version of this attack survives an operator who looks at their
own gateway and their own pool.

### The rest of the surface

- **The dashboard has no authentication and listens on every interface by
  default.** `dashboardHost` is empty, meaning every interface, because the
  common case is a container or headless box, where binding to `127.0.0.1`
  makes the page unreachable from the machine you are sitting at. The cost is
  that anyone who can reach the port can rewrite `config.json`. On an untrusted
  network, set `dashboardHost` to `127.0.0.1` and use an SSH tunnel, or put it
  behind an authenticating proxy.
- **Anyone who can reach the dashboard can make switchyard read your gateways
  four times a second**, by holding the shares stream (`/shares/stream`) open —
  the same small status-page read it always does, just often. That stream also
  reveals when each rig's shares are accepted. Neither is more than the page
  already shows, but both last as long as the connection does.
- **Config is the only way in.** No path changes the running system without
  going through `config.json`. The UI is a convenience, never a requirement.
- **Builds are reproducible from this repo**, and the running version is in the
  footer and from `switchyard -version`.

---

## This is not a hash-hopping tool

Worth being explicit, since "a proxy that moves miners between pools" describes
both.

**What it is for:** pointing more pools at your hardware than your hardware can
point at itself. Most miners accept one primary pool and treat the rest as
failover. If you want three pools each getting a third of your hashrate,
something has to sit in front and divide it.

**What it deliberately does not do:** read pool difficulty, round state, queue
depth, or recent luck. It cannot — it never speaks to a pool. The only input to
the schedule is the chain producing a block, plus two dwell limits. There is no
signal available to it that hopping could be based on.

**On a TIDES pool it wouldn't be effective anyway.** TIDES pays on a share window
measured in accepted work, so a share's value doesn't depend on when in a round
it arrives. Classic pool-hopping targets **proportional** schemes, where early
shares in a round are worth more than late ones; that asymmetry is what makes
hopping profitable, and TIDES has none of it.

**The scheduling is deliberately unpredictable.** Rotations fire on blocks
nobody controls, so you cannot time which pool a rig is on. The split across
pools is a fixed ratio set in advance — even by default — and the fairness band
exists to *flag* a pool that is not getting the share it was promised, not to help
you deviate from it. A tool built for hopping would want the opposite: control over
*timing*, so it could pile onto a pool early in its round and leave before the
end.

Weighting pools unevenly is a legitimate thing to want, and switchyard does it
(see [Custom split](#custom-split)) — but it is not that lever. The inputs
are still only the chain and a fixed ratio you chose ahead of time; nothing
reacts to where a pool is in its round, which is the one thing hopping needs.
Under TIDES there is nothing to hop anyway, for the reason above.

---

## Versions and releases

The git tag is the only place a version is written down — no version file, no
constant, because two places to write it down is two places to disagree.

Tagged releases publish checksums, binaries for linux (amd64/arm64), macOS
(arm64) and Windows (amd64), and a multi-arch image to
`ghcr.io/insulince/switchyard`. A working-tree build honestly reports `dev`.

[SemVer](https://semver.org/). `config.json` carries its own format version,
`configVersion`; a file from an older switchyard is converted on startup (see
[Upgrading from before 1.0](#upgrading-from-before-10)), and one from a newer
switchyard is refused rather than misread.

## Contributing

Issues and pull requests welcome. CI runs `gofmt`, `go vet`, `go test -race` and a
syntax check of the embedded dashboard. There is a [justfile](justfile) with the
same checks:

```
just            # list every recipe
just check      # gofmt, the embedded page, vet, race tests
just run        # build and run against ./config.json
just perf       # dashboard URL with the performance HUD enabled
```

`just` is [optional](https://github.com/casey/just) — every recipe is a plain command you can run yourself.

## Donations

If switchyard is useful to you, donations are accepted at: `bc1q8p0tut4cx4radkg3r6qja9szd4ay8v9pjp9hf0`
