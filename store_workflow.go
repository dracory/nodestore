package nodestore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"sort"
	"uuid"

	"github.com/dracory/entitystore"
)

func (st *Store) WorkflowCount(ctx context.Context, query WorkflowQueryInterface) (int64, error) {
	if query == nil {
		return 0, errors.New("workflow count: query is nil")
	}
	// entitystore can only count on entity columns; the deployed filter is
	// an attribute, so counting with it still requires loading the list
	// (documented limitation — same as the workflow_id counts).
	if query.HasDeployed() || query.HasPaused() {
		list, err := st.WorkflowList(ctx, query.WithCountOnly(true))
		if err != nil {
			return 0, err
		}
		return int64(len(list)), nil
	}
	entityQuery := entitystore.EntityQuery().WithEntityType(EntityTypeWorkflow)
	if query.HasID() {
		entityQuery.WithID(query.GetID())
	}
	if query.HasName() {
		entityQuery.WithEntityHandle(query.GetName())
	}
	return st.entityStore.EntityCount(ctx, entityQuery)
}

func (st *Store) WorkflowCreate(ctx context.Context, workflow WorkflowInterface) error {
	if workflow == nil {
		return errors.New("workflow create: workflow is nil")
	}
	if err := validateWorkflowCredentialSentinels(workflow); err != nil {
		return err
	}
	unlock := st.lockWorkflow(workflow.GetID())
	defer unlock()
	impl, ok := workflow.(*workflowImplementation)
	if !ok {
		return errors.New("workflow create: unsupported implementation")
	}
	attrs, err := impl.attributes()
	if err != nil {
		return err
	}
	// Validate children BEFORE persisting anything so a foreign
	// implementation errors loudly instead of being silently dropped.
	nodes, edges, err := workflowChildren(impl)
	if err != nil {
		return err
	}
	// The workflow row, its attributes, and all child rows are one logical
	// import. Keep them in one transaction so a large or invalid child write
	// cannot leave a parent workflow with an incomplete graph. Orphan claims
	// are resolved inside the transaction too: ownership is not committed
	// until the import commits, so a pre-transaction claim can be stale.
	return transactionWithBusyRetry(ctx, st.entityStore, func(txEntityStore entitystore.StoreInterface) error {
		txStore := st.storeForTransaction(txEntityStore)
		nodes, edges, claims, err := txStore.prepareWorkflowChildren(ctx, impl.entity.GetID(), nodes, edges, nil, nil)
		if err != nil {
			return err
		}
		return txStore.workflowCreateInTransaction(ctx, impl, attrs, nodes, edges, claims)
	})
}

func (st *Store) storeForTransaction(txEntityStore entitystore.StoreInterface) *Store {
	return &Store{
		entityStore:      txEntityStore,
		credentialCipher: st.credentialCipher,
		debugEnabled:     st.debugEnabled,
		logger:           st.logger,
	}
}

func (st *Store) workflowCreateInTransaction(ctx context.Context, impl *workflowImplementation, attrs map[string]string, nodes []*nodeImplementation, edges []*edgeImplementation, claims map[string]string) error {
	if err := st.entityStore.EntityCreate(ctx, impl.entity); err != nil {
		return err
	}
	if err := st.entityStore.AttributesSet(ctx, impl.entity.GetID(), attrs); err != nil {
		return err
	}
	stampViewGroupMembership(impl, nodes)
	if err := st.persistWorkflowChildren(ctx, impl.entity.GetID(), nodes, edges, nil, nil, claims); err != nil {
		return err
	}
	// P5: view.groups → node_group entities (entities are the
	// authoritative store; the blob key is stripped by attributes()).
	return st.syncWorkflowGroups(ctx, impl)
}

// WorkflowDeleteByID deletes the workflow AND its child node/edge
// entities plus workflow-owned runtime context (cascade — documented
// behavior; children and owned state are never orphaned). Context
// values with no workflow owner, including global context, are preserved.
func (st *Store) WorkflowDeleteByID(ctx context.Context, id string) error {
	unlock := st.lockWorkflow(id)
	defer unlock()
	if err := st.deleteWorkflowChildren(ctx, id); err != nil {
		return err
	}
	if err := st.ContextValueDeleteByWorkflowID(ctx, id); err != nil {
		return err
	}
	_, err := st.entityStore.EntityDelete(ctx, id)
	return err
}

func (st *Store) WorkflowFindByID(ctx context.Context, id string) (WorkflowInterface, error) {
	entity, err := st.entityStore.EntityFindByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if entity == nil || entity.GetType() != EntityTypeWorkflow {
		return nil, nil
	}
	return st.workflowFromEntity(ctx, entity)
}

func (st *Store) WorkflowFindByName(ctx context.Context, name string) (WorkflowInterface, error) {
	entity, err := st.entityStore.EntityFindByHandle(ctx, EntityTypeWorkflow, unifyName(name))
	if err != nil {
		return nil, err
	}
	if entity == nil {
		return nil, nil
	}
	return st.workflowFromEntity(ctx, entity)
}

// WorkflowList lists workflows. entitystore can only filter on entity
// columns (type/handle/dates), so attribute criteria are applied in
// memory, then offset/limit. Children (nodes/edges) are loaded eagerly
// per workflow — see workflowFromEntity.
func (st *Store) WorkflowList(ctx context.Context, query WorkflowQueryInterface) ([]WorkflowInterface, error) {
	if query == nil {
		query = WorkflowQuery()
	}
	if err := query.Validate(); err != nil {
		return nil, err
	}

	entityQuery := entitystore.EntityQuery().WithEntityType(EntityTypeWorkflow)
	if query.HasID() {
		entityQuery.WithID(query.GetID())
	}
	if query.HasName() {
		entityQuery.WithEntityHandle(query.GetName())
	}
	entityQuery.WithPrefetchAttributes()

	entities, err := st.entityStore.EntityList(ctx, entityQuery)
	if err != nil {
		return nil, err
	}

	matched := make([]WorkflowInterface, 0, len(entities))
	for _, entity := range entities {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		workflow, err := st.workflowFromEntityWithAttrs(ctx, entity, entity.GetTempKeys())
		if err != nil {
			return nil, err
		}
		if query.HasDeployed() && workflow.GetDeployed() != query.GetDeployed() {
			continue
		}
		if query.HasPaused() && workflow.GetPaused() != query.GetPaused() {
			continue
		}
		matched = append(matched, workflow)
	}

	sort.SliceStable(matched, func(i, j int) bool {
		if query.GetSortOrder() == DESC {
			return matched[i].GetCreatedAt().After(matched[j].GetCreatedAt())
		}
		return matched[i].GetCreatedAt().Before(matched[j].GetCreatedAt())
	})

	if query.HasOffset() && query.GetOffset() < uint64(len(matched)) {
		matched = matched[query.GetOffset():]
	}
	if query.HasLimit() && query.GetLimit() < uint64(len(matched)) {
		matched = matched[:query.GetLimit()]
	}
	return matched, nil
}

// WorkflowTrashByID soft-deletes a workflow into the entitystore trash
// (children are left in place — restore semantics, same as before)
func (st *Store) WorkflowTrashByID(ctx context.Context, id string) error {
	_, err := st.entityStore.EntityTrash(ctx, id)
	return err
}

func (st *Store) WorkflowUpdate(ctx context.Context, workflow WorkflowInterface) error {
	if workflow == nil {
		return errors.New("workflow update: workflow is nil")
	}
	if err := validateWorkflowCredentialSentinels(workflow); err != nil {
		return err
	}
	unlock := st.lockWorkflow(workflow.GetID())
	defer unlock()
	impl, ok := workflow.(*workflowImplementation)
	if !ok {
		return errors.New("workflow update: unsupported implementation")
	}
	attrs, err := impl.attributes()
	if err != nil {
		return err
	}
	nodes, edges, err := workflowChildren(impl)
	if err != nil {
		return err
	}

	// Snapshot and write children in one transaction. Besides avoiding
	// partial saves, this keeps orphan ownership claims uncommitted until
	// every child write succeeds — a failed update must not attach rows with
	// their old settings to the workflow.
	return transactionWithBusyRetry(ctx, st.entityStore, func(txEntityStore entitystore.StoreInterface) error {
		txStore := st.storeForTransaction(txEntityStore)

		// Snapshot existing children so removed ones get deleted and the
		// diff decides which survivors actually need writes — unchanged
		// children are skipped entirely instead of being rewritten on every
		// save (a full-document update of a large workflow is thousands of
		// queries on remote databases).
		existingNodes, existingEdges, err := txStore.workflowChildrenByID(ctx, impl.entity.GetID())
		if err != nil {
			return err
		}
		nodes, edges, claims, err := txStore.prepareWorkflowChildren(ctx, impl.entity.GetID(), nodes, edges, existingNodes, existingEdges)
		if err != nil {
			return err
		}

		if err := txStore.entityStore.EntityUpdate(ctx, impl.entity); err != nil {
			return err
		}
		if err := txStore.entityAttributesReplace(ctx, impl.entity.GetID(), attrs, workflowManagedAttributes); err != nil {
			return err
		}
		stampViewGroupMembership(impl, nodes)
		if err := txStore.persistWorkflowChildren(ctx, impl.entity.GetID(), nodes, edges, existingNodes, existingEdges, claims); err != nil {
			return err
		}
		// P5: view.groups → node_group entities (see WorkflowCreate).
		return txStore.syncWorkflowGroups(ctx, impl)
	})
}

// stampViewGroupMembership resolves view["groups"] membership onto the
// desired child nodes BEFORE the attribute diff runs. The wire format
// carries group membership only in the view — without this stamp every
// grouped node would diff as changed (group_id "" vs persisted id) and
// be rewritten twice: once by persistWorkflowChildren, once by
// syncWorkflowGroups' re-stamp. Mutates the node implementations in
// place — they are the caller's objects, so the stamped membership is
// visible to the caller after save (matching what a reload would show).
func stampViewGroupMembership(w *workflowImplementation, nodes []*nodeImplementation) {
	memberOf := viewGroupMembership(w.view)
	if memberOf == nil {
		return
	}
	for _, n := range nodes {
		n.SetGroupID(memberOf[n.GetID()])
	}
}

// workflowChildren extracts the concrete implementations from a
// workflow's node/edge slices. Foreign implementations are a loud
// error — they can never be silently dropped (the old blob path did).
func workflowChildren(w *workflowImplementation) ([]*nodeImplementation, []*edgeImplementation, error) {
	nodes := make([]*nodeImplementation, 0, len(w.nodes))
	for _, n := range w.nodes {
		impl, ok := n.(*nodeImplementation)
		if !ok {
			return nil, nil, errors.New("workflow children: unsupported NodeInterface implementation — use nodestore.NewNode")
		}
		nodes = append(nodes, impl)
	}
	edges := make([]*edgeImplementation, 0, len(w.edges))
	for _, e := range w.edges {
		impl, ok := e.(*edgeImplementation)
		if !ok {
			return nil, nil, errors.New("workflow children: unsupported EdgeInterface implementation — use nodestore.NewEdge")
		}
		edges = append(edges, impl)
	}
	return nodes, edges, nil
}

// workflowChildrenByID loads the currently persisted child
// implementations for a workflow, keyed by entity ID. Attributes come
// back prefetched (EntityListByAttribute batch-loads them), so the diff
// in persistWorkflowChildren costs a handful of queries regardless of
// workflow size.
func (st *Store) workflowChildrenByID(ctx context.Context, workflowID string) (map[string]*nodeImplementation, map[string]*edgeImplementation, error) {
	nodes, err := st.NodeList(ctx, NodeQuery().WithWorkflowID(workflowID))
	if err != nil {
		return nil, nil, err
	}
	nodeMap := make(map[string]*nodeImplementation, len(nodes))
	for _, n := range nodes {
		impl, ok := n.(*nodeImplementation)
		if !ok {
			return nil, nil, errors.New("workflow children: unsupported NodeInterface implementation")
		}
		nodeMap[impl.GetID()] = impl
	}
	edges, err := st.EdgeList(ctx, EdgeQuery().WithWorkflowID(workflowID))
	if err != nil {
		return nil, nil, err
	}
	edgeMap := make(map[string]*edgeImplementation, len(edges))
	for _, e := range edges {
		impl, ok := e.(*edgeImplementation)
		if !ok {
			return nil, nil, errors.New("workflow children: unsupported EdgeInterface implementation")
		}
		edgeMap[impl.GetID()] = impl
	}
	return nodeMap, edgeMap, nil
}

// nodeAttributesEqual reports whether two node implementations serialize
// to identical managed attributes. attributes() is deterministic (encoding/json
// sorts map keys), so equality here means the persisted row would not change.
func nodeAttributesEqual(a, b *nodeImplementation) bool {
	aa, err := a.attributes()
	if err != nil {
		return false
	}
	bb, err := b.attributes()
	if err != nil {
		return false
	}
	return maps.Equal(aa, bb)
}

// edgeAttributesEqual is the edge counterpart of nodeAttributesEqual.
func edgeAttributesEqual(a, b *edgeImplementation) bool {
	return maps.Equal(a.attributes(), b.attributes())
}

// prepareWorkflowChildren dedupes repeated child ids and resolves
// orphan ownership claims BEFORE any row is written. Validation errors
// (a child id owned by another workflow or entity type) fire here — ahead
// of the workflow row write — instead of surfacing mid-save.
func (st *Store) prepareWorkflowChildren(ctx context.Context, workflowID string,
	nodes []*nodeImplementation, edges []*edgeImplementation,
	existingNodes map[string]*nodeImplementation, existingEdges map[string]*edgeImplementation) ([]*nodeImplementation, []*edgeImplementation, map[string]string, error) {

	// The editor derives edge ids from the canvas connection tuple, so a
	// duplicated connection yields the same id twice — collapse repeats
	// (last wins) before they can race the same PRIMARY key.
	nodes = dedupeChildren(nodes)
	edges = dedupeChildren(edges)

	// Children absent from the workflow_id join may still have an entity
	// row — an interrupted earlier save commits EntityCreate before
	// AttributesSet, leaving an orphan invisible to the join. Resolve all
	// missing ids in two queries so those rows route through update
	// (re-attaching workflow_id) instead of a duplicate-key insert.
	claims, err := st.childEntityClaims(ctx, workflowID, nodes, edges, existingNodes, existingEdges)
	if err != nil {
		return nil, nil, nil, err
	}
	return nodes, edges, claims, nil
}

// persistWorkflowChildren creates new child entities, updates changed
// existing ones and deletes children missing from the desired set.
// Children whose serialized attributes match the persisted row are
// skipped — no EntityUpdate, no attribute writes, updated_at untouched.
// A nil existing map means "create all" (the create path). Nodes and
// edges must already be deduped and claims resolved — see
// prepareWorkflowChildren.
func (st *Store) persistWorkflowChildren(ctx context.Context, workflowID string,
	nodes []*nodeImplementation, edges []*edgeImplementation,
	existingNodes map[string]*nodeImplementation, existingEdges map[string]*edgeImplementation,
	claims map[string]string) error {

	if err := st.claimWorkflowChildren(ctx, workflowID, claims); err != nil {
		return err
	}
	for _, node := range nodes {
		node.SetWorkflowID(workflowID)
		if existing, ok := existingNodes[node.GetID()]; ok {
			delete(existingNodes, node.GetID())
			if nodeAttributesEqual(node, existing) {
				continue
			}
			if err := st.NodeUpdate(ctx, node); err != nil {
				return err
			}
		} else if claims[node.GetID()] == EntityTypeNode {
			if err := st.NodeUpdate(ctx, node); err != nil {
				return err
			}
		} else if err := st.NodeCreate(ctx, node); err != nil {
			return err
		}
	}
	for _, edge := range edges {
		edge.SetWorkflowID(workflowID)
		if existing, ok := existingEdges[edge.GetID()]; ok {
			delete(existingEdges, edge.GetID())
			if edgeAttributesEqual(edge, existing) {
				continue
			}
			if err := st.EdgeUpdate(ctx, edge); err != nil {
				return err
			}
		} else if claims[edge.GetID()] == EntityTypeEdge {
			if err := st.EdgeUpdate(ctx, edge); err != nil {
				return err
			}
		} else if err := st.EdgeCreate(ctx, edge); err != nil {
			return err
		}
	}
	// Anything left in the existing sets was removed from the workflow.
	for id := range existingNodes {
		if err := st.NodeDeleteByID(ctx, id); err != nil {
			return err
		}
	}
	for id := range existingEdges {
		if err := st.EdgeDeleteByID(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// dedupeChildren collapses repeated child ids (last wins, order kept).
// The editor derives edge ids from the canvas connection tuple, so a
// duplicated connection produces the same id twice; without this both
// copies would attempt INSERT and the second hits a duplicate PRIMARY
// key. Children with no id yet pass through untouched.
func dedupeChildren[T interface{ GetID() string }](items []T) []T {
	positions := make(map[string]int, len(items))
	out := make([]T, 0, len(items))
	for _, item := range items {
		id := item.GetID()
		if id == "" {
			out = append(out, item)
			continue
		}
		if prev, ok := positions[id]; ok {
			out[prev] = item
			continue
		}
		positions[id] = len(out)
		out = append(out, item)
	}
	return out
}

func workflowOwnershipAttributeID(entityID string) string {
	sum := sha256.Sum256([]byte("nodestore-workflow-ownership\x00" + entityID + "\x00" + ATTRIBUTE_WORKFLOW_ID))
	var raw uuid.UUID
	copy(raw[:], sum[:16])
	raw[6] = (raw[6] & 0x0f) | 0x80
	raw[8] = (raw[8] & 0x3f) | 0x80
	return raw.String()
}

// claimWorkflowChildren atomically attaches pre-existing child rows to the
// workflow before they are updated. childEntityClaims only observes ownership;
// this write is the actual claim. A missing workflow_id row is inserted under
// the attribute table's unique (entity_id, attribute_key) key, and an empty
// owner is claimed by compare-and-swap, so a concurrent import cannot repeat
// the same stale ownership check and overwrite the first owner after it
// commits. Claim ids are sorted so concurrent multi-child imports write the
// rows in one deterministic order.
func (st *Store) claimWorkflowChildren(ctx context.Context, workflowID string, claims map[string]string) error {
	if len(claims) == 0 {
		return nil
	}
	ids := make([]string, 0, len(claims))
	for id := range claims {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		ownerAttr, err := st.entityStore.AttributeFind(ctx, id, ATTRIBUTE_WORKFLOW_ID)
		if err != nil {
			return fmt.Errorf("workflow child %s: read ownership claim: %w", id, err)
		}
		if ownerAttr == nil {
			attr := entitystore.NewAttribute().
				SetEntityID(id).
				SetKey(ATTRIBUTE_WORKFLOW_ID).
				SetValue(workflowID)
			// Older attribute tables can lack the composite
			// (entity_id, attribute_key) unique index. The deterministic
			// primary key still makes concurrent first-time ownership
			// inserts conflict with each other on those tables.
			attr.SetID(workflowOwnershipAttributeID(id))
			if err := st.entityStore.AttributeCreate(ctx, attr); err != nil {
				return fmt.Errorf("workflow child %s: claim ownership: %w", id, err)
			}
			continue
		}

		owner := ownerAttr.GetValue()
		if owner == workflowID {
			continue
		}
		if owner != "" {
			return fmt.Errorf("workflow child %s: id already used by workflow %s", id, owner)
		}
		claimed, err := st.entityStore.AttributeCompareAndSwap(ctx, id, ATTRIBUTE_WORKFLOW_ID, "", workflowID)
		if err != nil {
			return fmt.Errorf("workflow child %s: claim ownership: %w", id, err)
		}
		if !claimed {
			return fmt.Errorf("workflow child %s: ownership changed during import", id)
		}
	}
	return nil
}

// childEntityClaims resolves desired children that are missing from the
// workflow_id join but may still own an entity row. EntityCreate commits
// before AttributesSet, so an interrupted save leaves an orphan row with
// no workflow_id attribute — invisible to EdgeList/NodeList, yet its
// PRIMARY key still blocks a fresh insert. One batched EntityList (ids +
// prefetched attributes) covers all missing children.
//
// The returned map holds id → entity type for rows that are safe to
// adopt (right type, unowned or already owned by this workflow). A row
// owned by a different entity type or workflow is a genuine id
// collision and fails loudly instead of surfacing as a duplicate-key
// error mid-save.
func (st *Store) childEntityClaims(ctx context.Context, workflowID string,
	nodes []*nodeImplementation, edges []*edgeImplementation,
	existingNodes map[string]*nodeImplementation, existingEdges map[string]*edgeImplementation) (map[string]string, error) {

	wantType := make(map[string]string, len(nodes)+len(edges))
	missing := make([]string, 0, len(nodes)+len(edges))
	for _, n := range nodes {
		id := n.GetID()
		if id == "" {
			continue
		}
		if _, ok := existingNodes[id]; ok {
			continue
		}
		wantType[id] = EntityTypeNode
		missing = append(missing, id)
	}
	for _, e := range edges {
		id := e.GetID()
		if id == "" {
			continue
		}
		if _, ok := existingEdges[id]; ok {
			continue
		}
		wantType[id] = EntityTypeEdge
		missing = append(missing, id)
	}
	if len(missing) == 0 {
		return nil, nil
	}

	entities, err := st.entityStore.EntityList(ctx, entitystore.EntityQuery().
		WithIDs(missing).WithPrefetchAttributes())
	if err != nil {
		return nil, err
	}
	claims := make(map[string]string, len(entities))
	for _, entity := range entities {
		id := entity.GetID()
		typ := wantType[id]
		if typ == "" {
			continue // not a desired child id (shouldn't happen)
		}
		if entity.GetType() != typ {
			return nil, fmt.Errorf("workflow child %s: id already used by %s entity", id, entity.GetType())
		}
		owner := entity.GetTempKeys()[ATTRIBUTE_WORKFLOW_ID]
		if owner != "" && owner != workflowID {
			return nil, fmt.Errorf("workflow child %s: id already used by workflow %s", id, owner)
		}
		claims[id] = typ
	}
	return claims, nil
}

// deleteWorkflowChildren removes all node/edge entities of a workflow.
func (st *Store) deleteWorkflowChildren(ctx context.Context, workflowID string) error {
	nodes, err := st.NodeList(ctx, NodeQuery().WithWorkflowID(workflowID))
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if err := st.NodeDeleteByID(ctx, n.GetID()); err != nil {
			return err
		}
	}
	edges, err := st.EdgeList(ctx, EdgeQuery().WithWorkflowID(workflowID))
	if err != nil {
		return err
	}
	for _, e := range edges {
		if err := st.EdgeDeleteByID(ctx, e.GetID()); err != nil {
			return err
		}
	}
	return nil
}

// loadWorkflowChildren populates w.nodes/w.edges from child entities
// (eager load-on-read: children are fetched once when the workflow is
// loaded and cached on the object — GetNodes()/GetEdges() never
// re-query, so engine hot paths are safe). Legacy JSON blob attributes
// parsed by workflowFromEntity remain as fallback only when the
// workflow has no child entities yet (unmigrated records).
func (st *Store) loadWorkflowChildren(ctx context.Context, w *workflowImplementation) error {
	nodes, err := st.NodeList(ctx, NodeQuery().WithWorkflowID(w.GetID()))
	if err != nil {
		return err
	}
	if len(nodes) > 0 {
		w.nodes = nodes
	}
	edges, err := st.EdgeList(ctx, EdgeQuery().WithWorkflowID(w.GetID()))
	if err != nil {
		return err
	}
	if len(edges) > 0 {
		w.edges = edges
	}
	return nil
}

func (st *Store) workflowFromEntity(ctx context.Context, entity entitystore.EntityInterface) (WorkflowInterface, error) {
	attrs, err := st.entityAttributes(ctx, entity.GetID())
	if err != nil {
		return nil, err
	}
	return st.workflowFromEntityWithAttrs(ctx, entity, attrs)
}

func (st *Store) workflowFromEntityWithAttrs(ctx context.Context, entity entitystore.EntityInterface, attrs map[string]string) (WorkflowInterface, error) {
	workflow, err := workflowFromEntity(entity, attrs)
	if err != nil {
		return nil, err
	}
	impl := workflow.(*workflowImplementation)
	if err := st.loadWorkflowChildren(ctx, impl); err != nil {
		return nil, err
	}
	// P5: view["groups"] is served from node_group entities; the blob
	// (if still present on an unmigrated record) is the fallback.
	if err := st.loadWorkflowGroups(ctx, impl); err != nil {
		return nil, err
	}
	return workflow, nil
}
