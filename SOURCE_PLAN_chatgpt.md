# Source plan (extracted 2026-09-01 from ChatGPT project 'Go Agents', conversation 'Design Go Agent Framework')

Share URL: https://chatgpt.com/g/g-p-692738c78c8881918063466ae2ddc84b-go-agents/shared/c/6a97150c-2e20-83e9-b596-8668c068aef2


---

## [0] assistant

After the deeper pass, I would commit to a smaller kernel than the earlier Fabric design, but make the job/resource model substantially stronger.

The architecture I think is defensible is not “Temporal + Ray + Zenoh + actors rewritten in Go.” It is a typed distributed work fabric with a deliberately small number of semantics, where networking and codecs are replaceable implementations.

The guiding rule is:

Own the semantics that make your programs portable; borrow the machinery that is already commoditized.

Current systems point in that direction. Ray's durable conceptual primitives remain tasks, stateful actors, object references, and resource-aware scheduling; its scheduler also considers data locality. 
Ray
+1
 Temporal has made queue priority and fairness first-class rather than treating them as application conventions. 
Temporal
 Kueue's 2026 design independently converges on admission, quotas, physical topology, fair sharing, preemption, and resource flavors for AI/HPC jobs. 
Kueue
+2
Kueue
+2

Those are strong signals.

The architecture I would now build
                         PROGRAMS

        ┌─────────┬──────────┬──────────┬─────────┐
        │ Service │ Workflow │  Agent   │  Swarm  │
        └────┬────┴────┬─────┴────┬─────┴────┬────┘
             │         │          │          │
             └─────────┴────┬─────┴──────────┘
                            │
                         EFFECTS
                            │
             ┌──────────────┼──────────────┐
             │              │              │
             ▼              ▼              ▼
          MESSAGE           WORK           DATA
        command/event       task      value/query/stream
             │              │              │
             └──────────────┼──────────────┘
                            │
                    CAPABILITY FABRIC
                            │
                  resource + placement
                            │
             ┌──────────────┼──────────────┐
             ▼              ▼              ▼
           LOCAL          ZENOH         CUSTOM LINK
                                           │
                                          QUIC
                            │
                            ▼
                    SCHEMA + PAYLOAD
                       Proto / Raw

There are eight core concepts:

Identity
Scope
Schema
Capability
Message
Task
Resource
Stream

Everything else is higher level.

That is my final cut.

1. Task should be the center of distributed computation

The earlier design still thought somewhat like an actor framework.

I don't anymore.

For distributed jobs, inference, robotics, agents, data processing, image work, builds, simulations, etc., the most valuable primitive is:

Go
result := fabric.Do(
    ctx,
    "vision.detect",
    input,
)

Conceptually:

Go
type Task[I, O any] struct {
    Capability CapabilityID
    Input      I

    Resources  Resources
    Placement  Placement

    Priority   Priority
    Queue      QueueID

    Deadline   time.Time
    Retry      RetryPolicy

    Durable    bool
}

A task is an invocation.

A capability is what can perform it.

A worker is merely somewhere it can run.

That distinction is foundational.

2. A worker advertises resources AND capabilities

Do not choose between the Ray model and capability routing.

Use both.

Ray correctly distinguishes logical CPU/GPU/custom resources and uses them for scheduler admission. 
Ray

So:

Go
type Resources struct {
    CPU    MilliCPU
    Memory Bytes

    GPU    uint16
    VRAM   Bytes

    Disk   Bytes

    Custom map[ResourceName]Quantity
}

A node could advertise:

resources:

CPU       8000m
RAM       32 GB
GPU       1
VRAM      24 GB

capabilities:

vision.detect@2
image.embed@1
llm.generate@1
ffmpeg.transcode@1
shell.exec@1

Resources answer:

Can this machine accommodate the work?

Capabilities answer:

Does this machine know how to perform the work?

Those should remain separate.

3. This also makes local LLMs fit naturally

This is where I think your instinct about local models is useful.

We should not introduce concepts like:

ModelWorker
InferenceNode
LLMAgent

into the kernel.

Instead:

capability:

llm.generate

with requirements:

model: qwen3-30b
GPU: 1
VRAM: 22GB

Or:

llm.embed
model: nomic-embed
GPU: optional

A task could therefore be:

Go
out, err := fabric.Do[GenerateResult](
    ctx,
    "llm.generate",
    GenerateRequest{
        Model:  "qwen3:30b",
        Prompt: prompt,
    },
    fabric.Require(
        fabric.VRAM(20<<30),
    ),
)

Nothing LLM-specific has contaminated the runtime.

4. And it scales into real distributed inference later

Modern inference makes this especially important.

vLLM now exposes several distinct forms of parallel deployment—data parallel, tensor parallel and expert parallel; its current data-parallel design replicates model instances to process independent request batches, while expert/tensor arrangements can span GPUs differently. 
vLLM
+1

That suggests our scheduler eventually needs one additional concept:

Allocation

A normal task requests one allocation:

1 GPU
16 GB VRAM

A distributed task can request a group:

Go
Resources{
    GPU: 8,
}

with topology:

Go
Placement{
    Gang: true,

    Topology: SameHost |
              SameRack |
              LowLatency,
}

We don't need to implement distributed tensor parallelism.

vLLM/etc. do that.

We need to be able to say:

Give this capability eight mutually compatible GPU slots, then launch the implementation there.

That is enormously useful beyond LLMs too.

Kueue's topology-aware placement of large distributed ML workloads is another indication that this belongs at the resource/job layer rather than inside an LLM abstraction. 
Kueue

5. Therefore add Allocation, but don't add a Kubernetes-sized scheduler

The minimal model becomes:

Task
 ↓
Requirements
 ↓
Admission
 ↓
Allocation
 ↓
Lease
 ↓
Execution
 ↓
Result

An allocation is:

Go
type Allocation struct {
    ID AllocationID

    Task TaskID

    Nodes []NodeAllocation

    Lease Lease

    Epoch uint64
}

For a simple HTTP task:

1 worker

For a robot task:

robot containing camera + actuator

For distributed inference:

4 GPU workers

For a map/reduce stage:

32 workers

Same abstraction.

That is powerful without being AI-specific.

6. Separate admission from placement

This is something the deeper scheduler research convinced me of.

They are different questions.

Admission

Should this job start now?

Considers:

quota
priority
fairness
budget
queue limits
resource availability
tenant policy
Placement

Given that it can start, where should it run?

Considers:

capability
CPU/GPU
memory/VRAM
data locality
network topology
latency
node health
affinity
anti-affinity

Kueue explicitly separates quota reservation/admission checks from the execution substrate, while Ray has its own feasible/available-node placement model. 
Kueue
+1

We should too.

7. Queue should therefore be a real object

Not merely:

Go
Priority int

Use:

Go
type Queue struct {
    ID QueueID

    Weight float64

    Quota Resources

    MaxRunning int
    MaxPending int

    Policy QueuePolicy
}

Example:

interactive
    weight 10
    max latency bias

agents
    weight 5

batch
    weight 1

background
    weight .25

And perhaps:

customer-a
customer-b
internal

Fairness should be schedulable.

Temporal added task-queue Priority & Fairness to GA in May 2026, and Kueue's current fair-sharing implementation explicitly tracks historical queue usage and weights queues accordingly. 
Temporal
+1

So this isn't speculative distributed-systems jewelry. It becomes important once the cluster is shared.

8. But only implement one simple scheduler initially

Do not implement Kueue.

v0:

Filter
   capability
   required resources
   health

Score
   locality
   free resources
   queue depth

Choose

Lease

Then add:

priority
weighted queue fairness
gang allocation
preemption

only later.

Design the API for them now.

Don't implement them now.

9. Capability is the strongest original abstraction

This is the part I would put at the heart of the framework.

Go
type Capability[I, O any] struct {
    Name    string
    Version Version

    Input  Schema[I]
    Output Schema[O]

    Resources Resources

    Traits Traits
}

Examples:

http.fetch
shell.exec
video.transcode

vision.detect
vision.segment

robot.navigate
robot.observe

llm.generate
llm.embed

map.merge

database.query

code.build

The implementation can be:

Go function
Rust process
Python worker
local binary
GPU service
robot
microcontroller
cloud API
agent

The caller doesn't care.

That is defensible differentiation.

10. I would make implementations extremely ordinary

This is important.

No mandatory actor DSL.

Go
fabric.Handle(
    "image.resize",

    func(
        ctx context.Context,
        req Resize,
    ) (ImageRef, error) {

        return resize(req)
    },
)

That should be enough.

Workers can use normal:

context.Context
Go functions
goroutines
channels

The runtime wraps them.

This avoids the “we invented a weird programming language inside Go” problem.

11. Stateful things get Cell

I would keep Cell, but demote it.

Go
fabric.Cell(
    "mission/controller",
    MissionState{},
    handleMission,
)

Use when you need:

serial state mutation
mailboxes
supervision
identity
long-lived behavior

Do not require cells for ordinary work.

This matches one good lesson from Ray: tasks handle stateless distributed functions, actors handle stateful workers; their documentation even recommends tasks when actor state isn't needed. 
Ray
+1

Our equivalent:

Task  = default computation
Cell  = stateful identity

Excellent separation.

12. I would no longer put a universal Effect algebra in the kernel

This is one place the red-team changed my opinion.

Effects are useful specifically for:

durable workflows
replayable cells
simulation

But forcing every handler to return:

Go
[]Effect

makes ordinary programs worse.

So:

Ordinary worker
Go
func(ctx context.Context, input I) (O, error)
Ordinary stateful cell
Go
func(ctx CellContext, state *S, msg M) error
Durable program
Go
func(ctx DurableContext, input I) error

where the durable context records operations.

Effect algebra remains an internal durable-runtime mechanism.

Much better.

13. Durable jobs and durable workflows are different

This distinction is worth protecting.

Durable task

Means:

job record survives
lease survives/reissues
completion survives
retry survives

Worker code can be ordinary non-deterministic code.

Excellent for:

image processing
LLM inference
HTTP jobs
builds
robot jobs
batch processing
Durable workflow

Means:

the orchestration program itself resumes
timers persist
child completions persist
signals persist

Potentially with deterministic/replay constraints.

That is much closer to Temporal.

Don't burden every distributed task with that machinery.

14. Implement durable Tasks before durable Workflows

This gives enormous usefulness quickly.

Storage table conceptually:

tasks

task_id
queue
capability
input_ref
state
priority

attempt
lease_owner
lease_epoch
lease_expiry

result_ref
error

created
started
finished

States:

Pending
Eligible
Leased
Running
Succeeded
Failed
Cancelled

That alone gives you a serious distributed job framework.

15. Lease fencing survives the red team

Absolutely keep it.

Go
type Lease struct {
    Owner NodeID
    Epoch uint64
    Until time.Time
}

Whenever ownership changes:

epoch++

An old worker cannot commit:

Result(epoch=7)

if current:

epoch=8

This handles one of the ugliest distributed-worker failure cases without pretending exactly-once execution exists.

16. Do not use “exactly once”

Use:

at-most-once attempt
at-least-once attempt
idempotent completion
fenced completion

At the business layer you can often achieve effectively-once outcomes.

But the framework documentation should be precise.

That improves credibility.

17. Keep Message semantics tiny

I would simplify my previous six-way distinction.

Core:

Command
Event
Query

That's it.

Command
do something
Event
something happened
Query
give me information

Value becomes a data API built on query/publication.

Task remains separate because it has durable lifecycle.

Stream remains separate because it has flow control.

Therefore:

Command
Event
Query

Task

Stream

Five operational semantics.

Clean.

18. Networking: don't rebuild Zenoh

This became substantially clearer after checking Zenoh 1.9.

Zenoh already centers on publishers/subscribers, queryables, storages and hierarchical key expressions. 
Zenoh
+1

And the current transport is a remarkably close match to our requirements. Zenoh 1.9 supports QUIC stream multiplexing, separate priority streams, reliable + best-effort traffic over one connection, flexible topology regions, and now an official Go binding. 
Zenoh
+1

So:

Make Zenoh the first remote fabric backend.

Not necessarily forever.

But first.

19. Own an interface above it

Something like:

Go
type Bus interface {
    Command(...)
    Publish(...)
    Subscribe(...)
    Query(...)

    Advertise(...)
    WatchPresence(...)
}

Implement:

bus/local
bus/zenoh

Potentially later:

bus/nats
bus/quic
bus/test

This gives us sovereignty over our API without reimplementing routing/discovery first.

20. Do not expose Zenoh key expressions as the whole application model

This is another refinement.

Internally Zenoh might use:

fabric/node/x/capability/vision.detect
fabric/scope/mission7/event/...

But users primarily deal in typed objects:

Go
fabric.Subscribe[Pose](...)

and:

Go
fabric.Resolve(
    capability.VisionDetect,
)

Allow selectors where useful.

Don't make string-routing patterns the core type system.

That protects refactorability.

21. Codecs: cut ruthlessly

I previously proposed:

Proto
Cap'n Proto
FlatBuffers
Raw
JSON
MessagePack optional

I would now ship:

PROTO
RAW

Period.

Debug JSON can be generated through Proto reflection.

Protobuf gives us mature schema evolution, including safe field additions and preservation of unknown fields in binary representations. 
Protocol Buffers
 Protobuf Editions are now an actively evolving supported mechanism; Edition 2026 was released with protoc 36.0 in August 2026. 
Protocol Buffers

So:

structured data → protobuf
bulk/media      → raw

Make Codec an extension point.

Do not build codec negotiation yet.

22. Schema still stays foundational

But simplify it.

Go
type SchemaID uint64

Every structured payload has:

schema name
major version
fingerprint

Example:

fabric.robot.Pose@2

The .proto descriptor is the source of truth.

This gets us:

typed Go APIs
cross-language workers
inspection
compatibility
schema registry
event replay

without inventing our own IDL.

23. Large values become ObjectRef

One Ray idea deserves to be copied nearly directly.

Ray separates computation references from the actual objects and stores large objects independently of the worker that produced them. 
Ray

We should have:

Go
type ObjectRef[T any] struct {
    ID     ObjectID
    Schema SchemaID

    Size Bytes
    Hash Hash
}

Then a task can return:

Go
ObjectRef[Video]

instead of sending 4 GB through the scheduler.

This is extremely important.

24. But don't immediately build a distributed shared-memory store

v0 ObjectStore:

local disk
memory
HTTP/Zenoh transfer

Content address it:

BLAKE3 hash

And let nodes cache.

Eventually:

peer fetch
replication
spill-to-disk
distributed cache

But those are optimizations.

The API survives.

25. Data locality naturally follows

Now placement can ask:

where are the inputs?

If Task A consumes:

ObjectRef XYZ

and:

node-7 already has XYZ

then placement favors node-7.

Ray explicitly performs locality-aware task scheduling based on where large task arguments already exist. 
Ray

This is an important connection between the object system and scheduler.

26. Streams remain independent

Do not represent camera frames or token streams as a million queue jobs.

Go
type Stream[T any] interface {
    Recv(context.Context) (T, error)
    Close() error
}

Configuration:

Go
type StreamPolicy struct {
    Reliability Reliability
    Backpressure Backpressure
    Priority Priority
}

Useful policies:

Reliable
BestEffort

Block
DropOldest
KeepLatest

That's enough initially.

27. QUIC/Zenoh makes this compelling for robots

Zenoh's current QUIC transport can multiplex independent priority streams, and 1.9's mixed reliability can carry reliable traffic over QUIC streams while best-effort traffic uses datagrams over the same connection. 
Zenoh

That naturally permits:

STOP COMMAND
   reliable/high priority

task results
   reliable/normal

pose
   best effort/high

video
   best effort/bulk

instead of separate networking stacks.

This is one of the strongest reasons to use Zenoh underneath.

28. Scope stays, but make it modest

Red-team correctly identified the risk of Scope becoming God.

So Scope means only:

A hierarchical lifetime and causality boundary.

Go
type Scope struct {
    ID     ScopeID
    Parent ScopeID
}

It provides:

cancellation
child lifetime
tracing grouping
task grouping
optional placement affinity

It does NOT automatically mean:

security tenant
consistency domain
database transaction
physical location

Those stay independent.

Much healthier.

29. Identity stays simple too
Go
type NodeID UUID
type TaskID UUID
type ScopeID UUID
type ObjectID Hash

Don't invent a universal URI-based ID system in v0.

Human-friendly names resolve through registries.

For example:

vision.detect
robot.orion
queue.interactive

Simple identifiers win.

30. Time: don't add HLC to the kernel

This is another idea I now reject for v0.

Use:

wall clock
monotonic durations
sequence numbers
lease authority

If distributed causal ordering later proves necessary, add HLC then.

Do not force every packet to pay for theoretical event ordering.

31. State consistency: don't expose five consistency levels

Also premature.

Provide two things:

Local state

Owned by a Cell.

Durable authoritative records

Owned by backing storage:

tasks
leases
queues
grants

Everything else belongs to specific storage implementations.

If we later need CRDTs or causal stores, plug them in.

32. Agents then become very elegant

Agent:

Cell
+
Brain
+
Tools/Capabilities
+
Memory

The agent does not own clustering.

The agent does not own tool execution.

The agent does not own distributed state.

It merely decides.

Go
type Brain interface {
    Decide(
        context.Context,
        Observation,
    ) (Decision, error)
}

A decision can submit:

Task
Command
Query

or return a result.

33. Delegated agents become ordinary jobs

This becomes surprisingly clean.

Instead of:

SpawnChildAgentSpecialFrameworkThing()

you can submit:

Go
child := fabric.Do(
    ctx,
    "agent.run",
    AgentRequest{
        Brain: "researcher",
        Goal: goal,
    },
)

The worker implementing agent.run may itself spawn cells or invoke LLMs.

The substrate doesn't care.

This means agents can run:

locally
on another CPU node
on a GPU node
on a robot
in cloud

using the same distributed job machinery.

34. Local model routing also becomes capability resolution

For example:

Task: llm.generate

Requirements:
    model=qwen3-30b
    context>=32k
    VRAM>=20GB

Preferences:
    same node
    low queue
    local model
    cost=0

If no suitable local worker:

cloud capability implementation

can satisfy it.

Again, the substrate doesn't contain an LLM router.

Capability resolution is the generic router.

That's a big conceptual simplification.

35. Swarms should mostly be task groups

This also got simpler.

A swarm is not a whole new distributed runtime.

Go
type Group interface {
    Members() []NodeID
    Watch() <-chan MembershipEvent
}

Then:

Go
fabric.Scatter(...)
fabric.Gather(...)
fabric.Map(...)

are essentially structured task submission over a dynamic group.

Domain-specific coordination lives above that.

For example:

robotics/coverage
robotics/formation
robotics/auction

not:

fabric/core/formation

Good boundary.

36. Behavior trees and workflows also sit above Task
BT Action
     │
     ▼
   Task
Workflow Step
     │
     ▼
   Task
Agent Tool
     │
     ▼
   Task
Swarm Work
     │
     ▼
   Task

This is why Task is the center.

There are multiple ways to decide what work exists.

There should be one way to run distributed work.

37. Security can initially be boring

Don't build an object-capability cryptosystem.

Start with:

node identity
mTLS
principal
capability allow list
scope/queue ACL

Conceptually:

Go
type Grant struct {
    Principal PrincipalID
    Capability Pattern
    Queue QueuePattern
}

Enough to secure the system.

Then add delegated/attenuated capability tokens when agents really need autonomous delegation.

38. Observability: use OpenTelemetry

Do not invent tracing.

Every Task automatically gets:

trace
parent span
task ID
scope ID
attempt
worker
queue
resource allocation

And the framework emits standard OpenTelemetry.

That's it.

39. The kernel boundaries become very defensible

I would organize it like this:

fabric/
│
├── schema/
├── capability/
├── scope/
│
├── message/
│   ├── command
│   ├── event
│   └── query
│
├── task/
│   ├── task
│   ├── attempt
│   ├── lease
│   └── result
│
├── resource/
│   ├── resources
│   ├── allocation
│   └── placement
│
├── queue/
│
├── object/
│
├── stream/
│
├── cell/
│
├── worker/
│
└── runtime/

Backends:

backend/
├── bus/
│   ├── local
│   └── zenoh
│
├── store/
│   ├── memory
│   ├── sqlite
│   └── postgres
│
└── object/
    ├── memory
    └── filesystem

Higher level:

agent/
workflow/
bt/
swarm/
robot/
llm/

That separation is excellent.

40. What we explicitly do NOT own

This is part of making the project defensible.

We don't build:

network routing protocol           → Zenoh
binary IDL                         → Protobuf
encryption protocol                → TLS/QUIC
distributed tensor parallelism     → vLLM/etc.
GPU kernels                        → inference engines
metrics/tracing protocol           → OpenTelemetry
Kubernetes replacement             → Kubernetes/Kueue if deployed there

We do own:

typed capabilities
distributed Task abstraction
resource declaration
portable placement
leases/fencing
queue semantics
ObjectRef
Scope
local/remote worker model
agent/workflow/swarm composition
excellent Go API

That is a credible amount of novelty.

41. Deployment doesn't have to require Kubernetes

This remains important.

The exact same worker:

Bash
fabric-worker

can participate from:

Mac
Linux VM
Pi
Jetson
bare cloud server
Docker
Kubernetes

Node starts:

Go
f := fabric.Open(...)

fabric.Provide(
    f,
    visionDetect,
)

f.Run()

Discovery through Zenoh.

Done.

That's a much more interesting developer experience than requiring a cloud control plane.

42. But Kubernetes can become an adapter

If later deployed on a serious GPU cluster:

Fabric Task
     ↓
Fabric admission / queue
     ↓
Kueue adapter
     ↓
Kubernetes

or perhaps simply let Kueue own admission at that deployment level.

Kueue already targets batch, HPC and AI/ML resource admission, including KubeRay and distributed ML workloads, so duplicating those cluster-administrator mechanisms would make little sense. 
Kueue

The core should work independently but integrate upward cleanly.

43. A powerful end-to-end example

Imagine three machines:

MacBook
  CPU 12
  RAM 32GB
  llm.generate:qwen-small
  code.build

Jetson
  GPU 1
  camera
  vision.detect
  robot.navigate

Server
  GPU 4
  RAM 256GB
  llm.generate:qwen-large
  vision.segment

Then:

Go
image := robot.Camera(ctx)

detections, _ :=
    fabric.Do[Detections](
        ctx,
        "vision.detect",
        image,
    )

answer, _ :=
    fabric.Do[Generation](
        ctx,
        "llm.generate",
        Prompt{...},
        fabric.RequireContext(32_000),
    )

Fabric determines:

vision.detect → Jetson

llm.generate:
    Mac if small model satisfies
    Server if large context required

Now submit 5,000 background inference tasks:

queue=batch

while a human sends an interactive query:

queue=interactive

Fairness/priority lets interactive work jump appropriately without starving batch jobs.

Same substrate.

44. Now make it a robot swarm

Ten robots advertise:

robot.move
camera.rgb
vision.detect
battery=...
position=...

Mission planner submits:

scan sectors 1..50

Placement favors:

capability
distance
battery
existing data
load

Tasks acquire leases.

Robot disappears.

Lease expires.

Sector gets reassigned.

No special distributed-agent mechanism.

That's the architecture working.

45. Now make it an agent swarm

Agents advertise:

agent.research
agent.code
agent.verify

Coordinator:

Go
research :=
    fabric.Do(
        ctx,
        "agent.research",
        question,
    )

implementation :=
    fabric.Do(
        ctx,
        "agent.code",
        research,
    )

review :=
    fabric.Do(
        ctx,
        "agent.verify",
        implementation,
    )

Those workers may invoke:

local LLM
remote API
search
shell
other capabilities

Again, same substrate.

46. The minimal API I want to defend

Everything above should boil down to something approaching:

Go
f := fabric.Open(config)

Provide work:

Go
fabric.Provide(
    f,
    "image.resize",
    resize,
)

Execute work:

Go
result, err :=
    fabric.Do[Result](
        ctx,
        "image.resize",
        request,
    )

Background/durable work:

Go
job, err :=
    fabric.Submit(
        ctx,
        "video.encode",
        request,
    )

Stateful process:

Go
fabric.Spawn(
    f,
    "mission-controller",
    controller,
)

Events:

Go
fabric.Publish(
    ctx,
    RobotOffline{ID: robot},
)

Queries:

Go
pose, err :=
    fabric.Query[Pose](
        ctx,
        robot,
    )

Streams:

Go
frames, _ :=
    fabric.Stream[Frame](
        ctx,
        "robot/orion/camera",
    )

That's enough API surface to do a frightening amount.

47. v0 scheduler algorithm

I would literally start this simple:

SUBMIT
   │
   ▼
QUEUE
   │
   ▼
ADMISSION
   │
   ├── queue allowed?
   ├── quota?
   └── concurrency?
   │
   ▼
FILTER NODES
   │
   ├── capability?
   ├── version?
   ├── resources?
   └── healthy?
   │
   ▼
SCORE
   │
   ├── input locality
   ├── current load
   └── scope affinity
   │
   ▼
ALLOCATE
   │
   ▼
LEASE
   │
   ▼
EXECUTE

That is enough.

No AI optimizer.

No SAT solver.

No global super-scheduler.

48. Invariants matter more than features

I would write these into the specification in capital letters.

I. Task ownership is fenced.

Only the current lease epoch can complete a task.

II. Resource reservation happens before execution.

A worker does not knowingly oversubscribe resources assigned by Fabric.

III. Large outputs travel by reference.

Schedulers never become bulk-data pipes.

IV. Stateful Cells have one logical writer.

No distributed shared mutation.

V. Streams have explicit backpressure/reliability.

No accidental unbounded queues.

VI. Network location never determines capability identity.

vision.detect is not 10.0.0.4:7000.

VII. Local execution is always available.

Networking is optional.

VIII. Remote failure is visible.

Local and remote APIs may look similar, but errors expose timeout, lost worker, rejected admission, expired lease, etc.

IX. Schema evolution is intentional.

Protobuf schema compatibility is part of CI.

X. Agents receive no magical distributed privileges.

They use the same capability/task system as everything else.

These invariants make the system defensible.

49. What I cut permanently from “foundation”

I would remove all of these from the initial architectural mandate:

HLC
CRDT framework
custom distributed KV store
custom network routing
custom QUIC protocol
Cap'n Proto
FlatBuffers
MessagePack
codec negotiation
universal URI identity
five distributed consistency levels
generic swarm consensus
built-in auction market
transactional Effect DSL everywhere
global event sourcing
distributed shared-memory object system
Kubernetes replacement
LLM-specific scheduler

Any one of those can return later.

None deserves to complicate the first principles.

50. What survives every pass

These have now survived the original design, the red-team attack, and the deeper external comparison:

Capability is more useful than host/service identity.

Task must be different from Message.

Task execution needs leases/fencing.

Resource requests and placement are foundational for serious distributed jobs.

Streams must remain separate from ordinary messages/jobs.

Large data needs references rather than scheduler transport.

Stateful actors/cells are useful but should not be the only programming model.

Agent, workflow, BT and swarm should compile down to ordinary work.

Local and distributed execution should share a programming model without pretending remote failure doesn't exist.

Networking/codecs should largely be borrowed.

That feels considerably more robust than the earlier designs.

Final shape

I would describe the project now as:

A Go-native typed distributed work fabric: declare capabilities and resources, submit work, and let the runtime safely place it across processes, machines, robots, GPUs and edge devices—with durable jobs, streams, stateful cells and composable higher-level agents/workflows on top.

Its conceptual equation is:

Fabric
 =
 Tasks
 + Capabilities
 + Resources
 + Queues
 + Leases
 + Objects
 + Streams
 + Messages
 + Cells

Then:

Agent
Workflow
Behavior Tree
Swarm
Robot
Local LLM
Batch Jobs
Distributed Inference

are applications of Fabric, not things baked into Fabric.

And externally:

Protobuf  → schema/wire
Zenoh     → distributed data/messaging substrate
QUIC      → underneath where appropriate
OTel      → observability
SQLite    → tiny deployments
Postgres  → durable larger deployments
Kueue/K8s → optional large-cluster admission
vLLM      → optional inference implementation

Zenoh is especially attractive right now because its 1.9 release gives us official Go support and exactly the mixed-priority/mixed-reliability QUIC machinery that edge/robot deployments need, while its pub/sub/queryable model already covers much of the communication substrate we'd otherwise spend months building. 
Zenoh
+1

This is the one I would commit to. It is small enough that a team can plausibly build the differentiated parts, but it leaves enough power in the foundations to grow into distributed jobs, agents, local-model fleets, GPU scheduling, robotics and swarms without changing the fundamental abstraction later.

The next artifact worth producing is a real v0 specification, not another architecture pass: ~10–15 Go interfaces/types, exact Task state machine, lease protocol, worker registration, resource representation, scheduler algorithm, Proto envelopes, Zenoh key layout, object lifecycle, and SQLite schema. That would be implementation-ready.

I can also monitor Zenoh/Ray/Temporal/Kueue/vLLM changes and flag anything that materially challenges this architecture.

---

## [1] user

I had a chef um

---

## [2] assistant

Right, sorry, just picking you up there. You had a chef...

---

## [3] user

Gimme the full spec 

---

## [4] assistant

Yes. I’ll treat the architecture from the last pass as the committed direction and turn it into an implementation-grade spec.

The spec will lock down: Capability, Task, Resource, Queue, Admission, Allocation, Lease/Fencing, ObjectRef, Stream, Command/Event/Query, Scope, Cell, Worker, Protobuf/Raw encoding, Zenoh backend boundaries, SQLite persistence, scheduler behavior, failure semantics, and the extension points for agents, local LLMs, workflows, robots, and swarms.

I’ll also make the important distinctions normative rather than aspirational:

Capability != Worker
Task       != Message
Task       != Attempt
Admission  != Placement
Resource   != Capability
Object     != Message Payload
Stream     != Event Sequence
Cell       != Task
Agent      != Runtime Primitive

And the execution spine will be:

Submit
   ↓
Queue
   ↓
Admission
   ↓
Capability Resolution
   ↓
Resource Filtering
   ↓
Placement
   ↓
Allocation
   ↓
Lease(epoch=N)
   ↓
Attempt
   ↓
Execute
   ↓
Fence Check
   ↓
Commit Result

With failure:

Worker dies
    ↓
Lease expires
    ↓
Allocation released
    ↓
Task becomes eligible
    ↓
New Attempt
    ↓
Lease(epoch=N+1)

old worker returns
    ↓
tries Commit(epoch=N)
    ↓
REJECTED

And large-data execution:

Producer
   ↓
ObjectRef<FrameBatch>
   ↓
Task
   ↓
Scheduler sees object locality
   ↓
prefer Node B
   ↓
Node B fetch/cache if necessary
   ↓
Capability executes
   ↓
ObjectRef<Result>

The most important design commitment is that distributed jobs are the foundation, while agents/LLMs/robots remain extremely natural consumers of it. That means llm.generate, agent.run, vision.detect, robot.navigate, code.build, and video.transcode all look like capabilities to the substrate rather than special subsystems.

I wasn't able to finish writing the downloadable spec artifact in this turn, so I don't want to pretend a file exists. The architecture itself is now settled enough that the next pass can be purely mechanical: the complete normative v0 spec and Go API, rather than another redesign. 
