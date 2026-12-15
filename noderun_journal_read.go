package nodestore

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	"github.com/dracory/entitystore"
)

// JournalInstanceView is the read-only current-state projection of one
// traveller instance. Payload text is deliberately absent: inspection exposes
// hash/size metadata only.
type JournalInstanceView struct {
	ID               string   `json:"id"`
	WorkflowID       string   `json:"workflow_id"`
	RootID           string   `json:"root_id"`
	ParentInstanceID string   `json:"parent_instance_id"`
	LocationNodeID   string   `json:"location_node_id"`
	State            string   `json:"state"`
	PayloadHash      string   `json:"payload_hash"`
	PayloadSize      int64    `json:"payload_size"`
	ClaimOwner       string   `json:"claim_owner"`
	ClaimExpiresAt   string   `json:"claim_expires_at"`
	QueueStatus      string   `json:"queue_status"`
	QueueSequence    int64    `json:"queue_sequence"`
	QueueEnqueuedAt  string   `json:"queue_enqueued_at"`
	Held             bool     `json:"held"`
	EligibleActions  []string `json:"eligible_actions"`
	CreatedAt        string   `json:"created_at"`
	UpdatedAt        string   `json:"updated_at"`
}

// JournalEventView is one immutable hop/lifecycle event in a traveller
// instance's timeline. Payload text is deliberately absent.
type JournalEventView struct {
	ID          string `json:"id"`
	InstanceID  string `json:"instance_id"`
	RootID      string `json:"root_id"`
	WorkflowID  string `json:"workflow_id"`
	EventType   string `json:"event_type"`
	FromNodeID  string `json:"from_node_id"`
	ToNodeID    string `json:"to_node_id"`
	Port        string `json:"port"`
	RunnerID    string `json:"runner_id"`
	Operator    string `json:"operator"`
	Reason      string `json:"reason"`
	PayloadHash string `json:"payload_hash"`
	PayloadSize int64  `json:"payload_size"`
	CreatedAt   string `json:"created_at"`
}

// JournalEdgeView is one lineage edge between traveller instances.
type JournalEdgeView struct {
	ID               string `json:"id"`
	ParentInstanceID string `json:"parent_instance_id"`
	ChildInstanceID  string `json:"child_instance_id"`
	EdgeType         string `json:"edge_type"`
	Ordinal          int64  `json:"ordinal"`
	WorkflowID       string `json:"workflow_id"`
	CreatedAt        string `json:"created_at"`
}

// JournalLineageView is the selected instance plus its direct parents,
// direct children, and connecting edges.
type JournalLineageView struct {
	Instance JournalInstanceView   `json:"instance"`
	Parents  []JournalInstanceView `json:"parents"`
	Children []JournalInstanceView `json:"children"`
	Edges    []JournalEdgeView     `json:"edges"`
}

func journalInt64(value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("journal integer %q: %w", value, err)
	}
	return n, nil
}

func journalInstanceFromAttrs(id string, attrs map[string]string) (JournalInstanceView, error) {
	size, err := journalInt64(attrs["payload_size"])
	if err != nil {
		return JournalInstanceView{}, err
	}
	seq, err := journalInt64(attrs[travellerAttrQueueSequence])
	if err != nil {
		return JournalInstanceView{}, err
	}
	status := attrs[travellerAttrQueueStatus]
	view := JournalInstanceView{
		ID:               id,
		WorkflowID:       attrs["workflow_id"],
		RootID:           attrs["root_id"],
		ParentInstanceID: attrs["parent_instance_id"],
		LocationNodeID:   attrs["location_node_id"],
		State:            attrs["state"],
		PayloadHash:      attrs["payload_hash"],
		PayloadSize:      size,
		ClaimOwner:       attrs["claim_owner"],
		ClaimExpiresAt:   attrs["claim_expires_at"],
		QueueStatus:      status,
		QueueSequence:    seq,
		QueueEnqueuedAt:  attrs[travellerAttrQueueEnqueuedAt],
		Held:             status == inboxStatusHeld || attrs["state"] == instanceStateParked,
		CreatedAt:        attrs["created_at"],
		UpdatedAt:        attrs["updated_at"],
	}
	locationView := RunLocationView{ID: id, State: view.State, Status: status}
	view.EligibleActions = locationEligibleActions(locationView)
	return view, nil
}

func journalEventFromAttrs(id string, attrs map[string]string) (JournalEventView, error) {
	size, err := journalInt64(attrs["payload_size"])
	if err != nil {
		return JournalEventView{}, err
	}
	return JournalEventView{
		ID:          id,
		InstanceID:  attrs["instance_id"],
		RootID:      attrs["root_id"],
		WorkflowID:  attrs["workflow_id"],
		EventType:   attrs["event_type"],
		FromNodeID:  attrs["from_node_id"],
		ToNodeID:    attrs["to_node_id"],
		Port:        attrs["port"],
		RunnerID:    attrs["runner_id"],
		Operator:    attrs["operator"],
		Reason:      attrs["reason"],
		PayloadHash: attrs["payload_hash"],
		PayloadSize: size,
		CreatedAt:   attrs["created_at"],
	}, nil
}

func journalEdgeFromAttrs(id string, attrs map[string]string) (JournalEdgeView, error) {
	ordinal, err := journalInt64(attrs["ordinal"])
	if err != nil {
		return JournalEdgeView{}, err
	}
	return JournalEdgeView{
		ID:               id,
		ParentInstanceID: attrs["parent_instance_id"],
		ChildInstanceID:  attrs["child_instance_id"],
		EdgeType:         attrs["edge_type"],
		Ordinal:          ordinal,
		WorkflowID:       attrs["workflow_id"],
		CreatedAt:        attrs["created_at"],
	}, nil
}

func journalEntityAttrs(ctx context.Context, st entitystore.StoreInterface, entityID string) (map[string]string, error) {
	list, err := st.EntityAttributeList(ctx, entityID)
	if err != nil {
		return nil, err
	}
	attrs := map[string]string{}
	for _, attr := range list {
		attrs[attr.GetKey()] = attr.GetValue()
	}
	return attrs, nil
}

// journalEntityAttrsFor returns an entity's attributes, preferring the
// batch-prefetched temp keys EntityListByAttribute already loaded —
// list paths must use this to avoid a per-entity attribute query.
func journalEntityAttrsFor(ctx context.Context, st entitystore.StoreInterface, e entitystore.EntityInterface) (map[string]string, error) {
	if attrs := e.GetTempKeys(); len(attrs) > 0 {
		return attrs, nil
	}
	return journalEntityAttrs(ctx, st, e.ID())
}

// JournalInstance returns one traveller instance when it belongs to the
// workflow. A missing or cross-workflow ID returns nil, nil.
func (st *Store) JournalInstance(ctx context.Context, workflowID, instanceID string) (*JournalInstanceView, error) {
	if st == nil || st.entityStore == nil || workflowID == "" || instanceID == "" {
		return nil, nil
	}
	entity, err := st.entityStore.EntityFindByID(ctx, instanceID)
	if err != nil || entity == nil || entity.GetType() != journalInstanceEntityType {
		return nil, err
	}
	attrs, err := journalEntityAttrs(ctx, st.entityStore, instanceID)
	if err != nil {
		return nil, err
	}
	if attrs["workflow_id"] != workflowID {
		return nil, nil
	}
	view, err := journalInstanceFromAttrs(instanceID, attrs)
	if err != nil {
		return nil, err
	}
	return &view, nil
}

// JournalInstances returns current traveller-instance state for one workflow,
// grouped readably by node location, state, then instance ID.
func (st *Store) JournalInstances(ctx context.Context, workflowID string) ([]JournalInstanceView, error) {
	out := []JournalInstanceView{}
	if st == nil || st.entityStore == nil || workflowID == "" {
		return out, nil
	}
	entities, err := st.entityStore.EntityListByAttribute(ctx, journalInstanceEntityType, "workflow_id", workflowID)
	if err != nil {
		return nil, err
	}
	for _, entity := range entities {
		attrs, err := journalEntityAttrsFor(ctx, st.entityStore, entity)
		if err != nil {
			return nil, err
		}
		view, err := journalInstanceFromAttrs(entity.ID(), attrs)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LocationNodeID != out[j].LocationNodeID {
			return out[i].LocationNodeID < out[j].LocationNodeID
		}
		if out[i].State != out[j].State {
			return out[i].State < out[j].State
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// JournalTimeline returns one instance's travel events oldest-first. The
// instance is validated against the workflow so a cross-workflow ID reports
// no rows rather than leaking another workflow's history.
func (st *Store) JournalTimeline(ctx context.Context, workflowID, instanceID string) ([]JournalEventView, error) {
	out := []JournalEventView{}
	if st == nil || st.entityStore == nil || workflowID == "" || instanceID == "" {
		return out, nil
	}
	instance, err := st.JournalInstance(ctx, workflowID, instanceID)
	if err != nil || instance == nil {
		return out, err
	}
	entities, err := st.entityStore.EntityListByAttribute(ctx, journalEventEntityType, "instance_id", instanceID)
	if err != nil {
		return nil, err
	}
	for _, entity := range entities {
		attrs, err := journalEntityAttrsFor(ctx, st.entityStore, entity)
		if err != nil {
			return nil, err
		}
		if attrs["workflow_id"] != workflowID {
			continue
		}
		view, err := journalEventFromAttrs(entity.ID(), attrs)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// JournalLineage returns the direct parent/child family around one traveller
// instance. Edges remain included even when a related instance has already
// aged out of the current-state table.
func (st *Store) JournalLineage(ctx context.Context, workflowID, instanceID string) (*JournalLineageView, error) {
	if st == nil || st.entityStore == nil || workflowID == "" || instanceID == "" {
		return nil, nil
	}
	instance, err := st.JournalInstance(ctx, workflowID, instanceID)
	if err != nil || instance == nil {
		return nil, err
	}
	entities, err := st.entityStore.EntityListByAttribute(ctx, journalEdgeEntityType, "workflow_id", workflowID)
	if err != nil {
		return nil, err
	}
	view := &JournalLineageView{
		Instance: *instance,
		Parents:  []JournalInstanceView{},
		Children: []JournalInstanceView{},
		Edges:    []JournalEdgeView{},
	}
	parentIDs := map[string]bool{}
	childIDs := map[string]bool{}
	for _, entity := range entities {
		attrs, err := journalEntityAttrsFor(ctx, st.entityStore, entity)
		if err != nil {
			return nil, err
		}
		edge, err := journalEdgeFromAttrs(entity.ID(), attrs)
		if err != nil {
			return nil, err
		}
		if edge.ParentInstanceID != instanceID && edge.ChildInstanceID != instanceID {
			continue
		}
		view.Edges = append(view.Edges, edge)
		if edge.ParentInstanceID == instanceID {
			childIDs[edge.ChildInstanceID] = true
		}
		if edge.ChildInstanceID == instanceID {
			parentIDs[edge.ParentInstanceID] = true
		}
	}
	loadRelated := func(ids map[string]bool) ([]JournalInstanceView, error) {
		out := []JournalInstanceView{}
		for id := range ids {
			related, err := st.JournalInstance(ctx, workflowID, id)
			if err != nil {
				return nil, err
			}
			if related != nil {
				out = append(out, *related)
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return out, nil
	}
	if view.Parents, err = loadRelated(parentIDs); err != nil {
		return nil, err
	}
	if view.Children, err = loadRelated(childIDs); err != nil {
		return nil, err
	}
	sort.Slice(view.Edges, func(i, j int) bool {
		if view.Edges[i].CreatedAt != view.Edges[j].CreatedAt {
			return view.Edges[i].CreatedAt < view.Edges[j].CreatedAt
		}
		if view.Edges[i].Ordinal != view.Edges[j].Ordinal {
			return view.Edges[i].Ordinal < view.Edges[j].Ordinal
		}
		return view.Edges[i].ID < view.Edges[j].ID
	})
	return view, nil
}
