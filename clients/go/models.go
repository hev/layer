package hevlayer

type JSONValue = interface{}

type LuxirCollectionName string

type CollectionList struct {
	Collections []string `json:"collections"`
}

type CollectionSchema struct {
	Fields map[string]CollectionField `json:"fields,omitempty"`
	Templates map[string]CollectionField `json:"templates,omitempty"`
	StoredResources map[string]map[string]interface{} `json:"stored_resources,omitempty"`
}

type CollectionField map[string]interface{}

type CreateCollectionRequest struct {
	Name LuxirCollectionName `json:"name"`
	Schema *CollectionSchema `json:"schema,omitempty"`
	WaitForReplicas CollectionReplicaRequirement `json:"wait_for_replicas,omitempty"`
	WaitForReplicasTimeoutMs int64 `json:"wait_for_replicas_timeout_ms,omitempty"`
}

type CreateCollectionResponse struct {
	Name string `json:"name"`
	Commit string `json:"commit"`
	Replicas CollectionReplicaResult `json:"replicas,omitempty"`
}

type DeleteCollectionRequest struct {
	Name LuxirCollectionName `json:"name"`
}

type DeleteCollectionResponse struct {
	Name string `json:"name"`
}

type UpdateCollectionSchemaResponse struct {
	Schema CollectionSchema `json:"schema"`
	Commit string `json:"commit"`
	Replicas CollectionReplicaResult `json:"replicas,omitempty"`
}

type CollectionReplicaRequirement interface{}

type CollectionReplicaResult struct {
	Wanted int64 `json:"wanted,omitempty"`
	Serving int64 `json:"serving,omitempty"`
	Outcome string `json:"outcome,omitempty"`
}

type UpdateCollectionRequest struct {
	RequestID string `json:"request_id,omitempty"`
	Docs []CollectionDocument `json:"docs,omitempty"`
	DeleteIds []string `json:"delete_ids,omitempty"`
	Commit *CollectionCommit `json:"commit,omitempty"`
	FieldMap map[string]string `json:"field_map,omitempty"`
	AllowDups bool `json:"allow_dups,omitempty"`
	AllOrNone bool `json:"all_or_none,omitempty"`
	ReturnIds bool `json:"return_ids,omitempty"`
	DropUnmapped bool `json:"drop_unmapped,omitempty"`
}

type CollectionDocument map[string]interface{}

type CollectionCommit struct {
	CommitWithinMs int64 `json:"commit_within_ms,omitempty"`
	BuildAuxIndexes []string `json:"build_aux_indexes,omitempty"`
	WaitForMerges bool `json:"wait_for_merges,omitempty"`
	MaxSegments int64 `json:"max_segments,omitempty"`
	WaitForReplicas CollectionReplicaRequirement `json:"wait_for_replicas,omitempty"`
	WaitForReplicasTimeoutMs int64 `json:"wait_for_replicas_timeout_ms,omitempty"`
}

type UpdateCollectionResponse struct {
	Status string `json:"status"`
	RequestID string `json:"request_id,omitempty"`
	UpdateVersion int64 `json:"update_version,omitempty"`
	Commit string `json:"commit,omitempty"`
	Replicas CollectionReplicaResult `json:"replicas,omitempty"`
	Ids []string `json:"ids,omitempty"`
	Errors []CollectionDocumentError `json:"errors,omitempty"`
	TotalErrors int64 `json:"total_errors,omitempty"`
	Error CollectionError `json:"error,omitempty"`
}

type CollectionError struct {
	Kind string `json:"kind,omitempty"`
	Code string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type CollectionDocumentError struct {
	Index int64 `json:"index,omitempty"`
	ID string `json:"id,omitempty"`
	Error CollectionError `json:"error,omitempty"`
}

type SearchCollectionRequest struct {
	Query CollectionQuery `json:"query,omitempty"`
	Filter []CollectionQuery `json:"filter,omitempty"`
	Fields []string `json:"fields,omitempty"`
	Limit *int64 `json:"limit,omitempty"`
	Offset int64 `json:"offset,omitempty"`
	CountLimit int64 `json:"count_limit,omitempty"`
	Sort interface{} `json:"sort,omitempty"`
	BatchSize int64 `json:"batch_size,omitempty"`
	GetScores bool `json:"get_scores,omitempty"`
	MinScore *float64 `json:"min_score,omitempty"`
	DocumentFormat string `json:"document_format,omitempty"`
	Ops map[string]interface{} `json:"ops,omitempty"`
	Collapse map[string]interface{} `json:"collapse,omitempty"`
	Diversify map[string]interface{} `json:"diversify,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	FreshnessMs int64 `json:"freshness_ms,omitempty"`
	MinCommit string `json:"min_commit,omitempty"`
	MinCommitTimeoutMs int64 `json:"min_commit_timeout_ms,omitempty"`
	TimeZone string `json:"time_zone,omitempty"`
	Flags []string `json:"flags,omitempty"`
	Profile bool `json:"profile,omitempty"`
	MaxParallel int64 `json:"max_parallel,omitempty"`
}

type CollectionQuery interface{}

type CollectionSearchBatch struct {
	Commit string `json:"commit,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Docs []CollectionDocument `json:"docs,omitempty"`
	Columns map[string]interface{} `json:"columns,omitempty"`
	RowCount int64 `json:"row_count,omitempty"`
	Offset int64 `json:"offset,omitempty"`
	Found interface{} `json:"found,omitempty"`
	FoundGte bool `json:"found_gte,omitempty"`
	Ops map[string]interface{} `json:"ops,omitempty"`
	More bool `json:"more,omitempty"`
	Error CollectionError `json:"error,omitempty"`
}

type CollectionStatsResponse struct {
	Collections []CollectionStatsEntry `json:"collections"`
	Totals CollectionStatsTotals `json:"totals"`
	DurationSeconds float64 `json:"duration_seconds,omitempty"`
}

type CollectionStatsEntry struct {
	Name string `json:"name"`
	Tenant string `json:"tenant,omitempty"`
	SchemaGen int64 `json:"schema_gen,omitempty"`
	Totals CollectionStatsTotals `json:"totals,omitempty"`
	Shards []map[string]interface{} `json:"shards,omitempty"`
}

type CollectionStatsTotals map[string]int64

type GraphConfig struct {
	Namespaces []string `json:"namespaces"`
}

type GraphReferenceRequest struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
}

type GraphDocumentRef struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	Revision string `json:"revision"`
}

type GraphLink struct {
	From GraphDocumentRef `json:"from"`
	To GraphDocumentRef `json:"to"`
	Kind string `json:"kind"`
	Provenance []GraphDocumentRef `json:"provenance"`
}

type GraphCitedLink struct {
	ID string `json:"id"`
	From GraphDocumentRef `json:"from"`
	To GraphDocumentRef `json:"to"`
	Kind string `json:"kind"`
	Provenance []GraphDocumentRef `json:"provenance"`
}

type GraphDeleteResult struct {
	Deleted bool `json:"deleted"`
}

type GraphLimits struct {
	Depth int64 `json:"depth"`
	Fanout int64 `json:"fanout"`
	Work int64 `json:"work"`
	Output int64 `json:"output"`
}

type GraphFederatedSeed struct {
	Namespace string `json:"$namespace"`
	ID string `json:"id"`
}

type GraphExpandRequest struct {
	Seeds []GraphDocumentRef `json:"seeds,omitempty"`
	SeedIds []GraphReferenceRequest `json:"seed_ids,omitempty"`
	FederatedRows []GraphFederatedSeed `json:"federated_rows,omitempty"`
	Limits GraphLimits `json:"limits"`
}

type GraphQuery struct {
	Seeds []GraphDocumentRef `json:"seeds,omitempty"`
	Target GraphDocumentRef `json:"target"`
	SeedIds []GraphReferenceRequest `json:"seed_ids,omitempty"`
	FederatedRows []GraphFederatedSeed `json:"federated_rows,omitempty"`
	Limits GraphLimits `json:"limits"`
}

type GraphCitedPath struct {
	Vertices []GraphDocumentRef `json:"vertices"`
	Links []GraphCitedLink `json:"links"`
}

type GraphResult struct {
	Paths []GraphCitedPath `json:"paths"`
}

type WorkIdentityWorkspace struct {
	WorkspaceID string `json:"workspace_id"`
	Label string `json:"label"`
}

type BundleRequest struct {
	Filters []interface{} `json:"filters"`
	IncludeAttributes []string `json:"include_attributes"`
	MaxRows int64 `json:"max_rows"`
}

type EdgeBundle struct {
	Content string `json:"content"`
	Manifest BundleManifest `json:"manifest"`
}

type BundleManifest struct {
	Version string `json:"version"`
	Namespace string `json:"namespace"`
	StableAsOf int64 `json:"stable_as_of"`
	Consistency string `json:"consistency"`
	RowCount int64 `json:"row_count"`
	Schema map[string]interface{} `json:"schema"`
	Tokenizers map[string]string `json:"tokenizers"`
	ContentHash string `json:"content_hash"`
}

type ProjectedSourceRequest struct {
	IncludeAttributes []string `json:"include_attributes"`
	Scan map[string]interface{} `json:"scan"`
}

type ProjectedSourceResponse struct {
	Rows []map[string]interface{} `json:"rows"`
	Source map[string]interface{} `json:"source"`
}

type CdcFailure struct {
	Error map[string]interface{} `json:"error"`
	Cdc CdcMutationReceipt `json:"cdc,omitempty"`
}

type CdcReplayRequest struct {
	ExpectedReceiptVersion int64 `json:"expectedReceiptVersion"`
}

type CdcMutationResponse struct {
	Cdc interface{} `json:"cdc"`
}

type CdcMutationReceipt struct {
	MutationID string `json:"mutationId"`
	Epoch string `json:"epoch"`
	NamespaceIncarnation string `json:"namespaceIncarnation"`
	Sequence int64 `json:"sequence"`
	ReceiptVersion int64 `json:"receiptVersion"`
	InputHash string `json:"inputHash"`
	State string `json:"state"`
	SourceVersion string `json:"sourceVersion,omitempty"`
	Destinations map[string]interface{} `json:"destinations"`
	Embedding map[string]interface{} `json:"embedding"`
	ReplayEligible bool `json:"replayEligible"`
}

type CdcObserveReceipt struct {
	Epoch string `json:"epoch"`
	NamespaceIncarnation string `json:"namespaceIncarnation"`
	ReceiptVersion int64 `json:"receiptVersion"`
	Namespace string `json:"namespace"`
	RequestBytes int64 `json:"requestBytes"`
	Capture CdcObserveInspection `json:"capture"`
	Mode string `json:"mode"`
	State string `json:"state"`
	MutationID string `json:"mutationId"`
	Sequence int64 `json:"sequence"`
	InputHash string `json:"inputHash"`
	Observation map[string]interface{} `json:"observation"`
	Destination map[string]interface{} `json:"destination"`
	ReplayEligible string `json:"replayEligible"`
}

type CdcObserveInspection struct {
	Name string `json:"name"`
	Mode string `json:"mode"`
	Ready string `json:"ready"`
	Namespaces []string `json:"namespaces"`
	Prefixes []string `json:"prefixes"`
	CapturedCount int64 `json:"capturedCount"`
	RetainedCount int64 `json:"retainedCount"`
	EvictedCount int64 `json:"evictedCount"`
	ProcessGaps map[string]int64 `json:"processGaps"`
	LastCapturedAt *int64 `json:"lastCapturedAt"`
	GapCount int64 `json:"gapCount"`
	Gaps map[string]int64 `json:"gaps"`
	CountersScope string `json:"countersScope"`
	Buffer map[string]interface{} `json:"buffer"`
	Destination map[string]interface{} `json:"destination"`
}

type CdcReference struct {
	Name string `json:"name"`
}

type CdcCondition struct {
	Type string `json:"type"`
	Status string `json:"status"`
	Reason *string `json:"reason"`
	Message *string `json:"message"`
	LastTransitionTime *string `json:"lastTransitionTime"`
}

type CdcInspection struct {
	Name string `json:"name"`
	Generation int64 `json:"generation"`
	ObservedGeneration *int64 `json:"observedGeneration"`
	SourceRef CdcReference `json:"sourceRef"`
	DestinationRef CdcReference `json:"destinationRef"`
	BufferRef CdcReference `json:"bufferRef"`
	Namespaces []string `json:"namespaces"`
	CaptureRequested string `json:"captureRequested"`
	CaptureState string `json:"captureState"`
	Ready bool `json:"ready"`
	Conditions []CdcCondition `json:"conditions"`
}

type LicenseSurfaceState struct {
	State string `json:"state"`
	SecondsToDeadline int64 `json:"seconds_to_deadline"`
	GraceSecondsRemaining int64 `json:"grace_seconds_remaining"`
}

type LicenseState struct {
	Valid bool `json:"valid"`
	State string `json:"state,omitempty"`
	Reason string `json:"reason,omitempty"`
	Sub string `json:"sub,omitempty"`
	Tier string `json:"tier,omitempty"`
	Features []string `json:"features,omitempty"`
	Limits map[string]int64 `json:"limits,omitempty"`
	Exp string `json:"exp,omitempty"`
	Gateway LicenseSurfaceState `json:"gateway"`
}

type CreatePipelineRequest struct {
	ID string `json:"id"`
	TargetNamespace string `json:"target_namespace"`
	DistanceMetric string `json:"distance_metric,omitempty"`
}

type Pipeline struct {
	ID string `json:"id"`
	TargetNamespace string `json:"target_namespace"`
	DistanceMetric string `json:"distance_metric"`
	CreatedAt string `json:"created_at"`
}

type PipelineList struct {
	Pipelines []Pipeline `json:"pipelines"`
}

type PipelineStatus struct {
	PipelineID string `json:"pipeline_id"`
	Status string `json:"status"`
	Counts map[string]int64 `json:"counts"`
	FailedReasons map[string]int64 `json:"failed_reasons"`
	PendingCount int64 `json:"pending_count"`
	ProcessingCount int64 `json:"processing_count"`
	FailedCount int64 `json:"failed_count"`
	IndexedRatePerMin float64 `json:"indexed_rate_per_min"`
	RateWindowSeconds int64 `json:"rate_window_seconds"`
}

type ClaimDocumentsRequest struct {
	Stage string `json:"stage,omitempty"`
	ClaimStage string `json:"claim_stage,omitempty"`
	Limit int64 `json:"limit,omitempty"`
	WorkerID string `json:"worker_id"`
	LeaseSeconds int64 `json:"lease_seconds,omitempty"`
	DocumentIdPrefix string `json:"document_id_prefix,omitempty"`
}

type ClaimDocumentsResponse struct {
	PipelineID string `json:"pipeline_id"`
	Stage string `json:"stage"`
	ClaimStage string `json:"claim_stage"`
	WorkerID string `json:"worker_id"`
	Documents []string `json:"documents"`
}

type HeartbeatDocumentsRequest struct {
	DocumentIds []string `json:"document_ids"`
	Stage string `json:"stage,omitempty"`
	WorkerID string `json:"worker_id"`
}

type SetDocumentsStageRequest struct {
	DocumentIds []string `json:"document_ids"`
	Stage string `json:"stage"`
	FromStage string `json:"from_stage,omitempty"`
	WorkerID string `json:"worker_id,omitempty"`
	CreateMissing bool `json:"create_missing,omitempty"`
}

type DocumentsStageResponse struct {
	PipelineID string `json:"pipeline_id"`
	Stage string `json:"stage"`
	Updated int64 `json:"updated"`
}

type StageDocumentResponse struct {
	PipelineID string `json:"pipeline_id"`
	DocumentID string `json:"document_id"`
	Stage string `json:"stage"`
	ChunkCount int64 `json:"chunk_count"`
	ChunkIds []string `json:"chunk_ids"`
}

type Chunk struct {
	ID string `json:"id"`
	Text string `json:"text,omitempty"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

type PutChunksRequest struct {
	Chunks []Chunk `json:"chunks"`
}

type GetChunksResponse []Chunk

type VectorEntry struct {
	ID string `json:"id"`
	Vector []float64 `json:"vector,omitempty"`
	Vectors [][]float64 `json:"vectors,omitempty"`
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

type PutVectorsRequest struct {
	Vectors []VectorEntry `json:"vectors"`
}

type CreateUdfRequest struct {
	ID string `json:"id"`
	Paused bool `json:"paused,omitempty"`
	Spec UdfSpec `json:"spec"`
}

type UpdateUdfRequest struct {
	Spec UdfSpec `json:"spec"`
}

type Udf struct {
	ID string `json:"id"`
	Spec UdfSpec `json:"spec"`
	Paused bool `json:"paused"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

type UdfList struct {
	Udfs []Udf `json:"udfs"`
}

type GetUdfResponse struct {
	Udf Udf `json:"udf"`
	Status UdfStatus `json:"status"`
}

type UdfStatus struct {
	QueryBudget UdfQueryBudget `json:"query_budget,omitempty"`
	Backfill UdfBackfillStatus `json:"backfill,omitempty"`
	UdfID string `json:"udf_id"`
	Paused bool `json:"paused"`
	ActiveNamespaces []string `json:"active_namespaces"`
	Discovery UdfDiscoveryStatus `json:"discovery"`
	Counts map[string]int64 `json:"counts"`
	PendingCount int64 `json:"pending_count"`
	ProcessingCount int64 `json:"processing_count"`
	FailedCount int64 `json:"failed_count"`
	IndexedRatePerMin float64 `json:"indexed_rate_per_min"`
	RateWindowSeconds int64 `json:"rate_window_seconds"`
}

type UdfDiscoveryStatus struct {
	ConsecutiveFailures int64 `json:"consecutive_failures,omitempty"`
	PauseReason string `json:"pause_reason,omitempty"`
	SweepsCompleted int64 `json:"sweeps_completed"`
	LastCompletedAt *string `json:"last_completed_at"`
}

type UdfBackfillStatus struct {
	Version string `json:"version"`
	ScanComplete bool `json:"scan_complete"`
	Pages int64 `json:"pages"`
	RowsScanned int64 `json:"rows_scanned"`
	Queries int64 `json:"queries"`
	MetadataRequests int64 `json:"metadata_requests"`
	GroupQueries int64 `json:"group_queries"`
	QueriedBytes int64 `json:"queried_bytes"`
	ReturnedBytes int64 `json:"returned_bytes"`
	RowsDone int64 `json:"rows_done"`
	HeldPending int64 `json:"held_pending"`
	HeldProcessing int64 `json:"held_processing"`
	HeldFailed int64 `json:"held_failed"`
	LegacyPending int64 `json:"legacy_pending"`
	LegacyProcessing int64 `json:"legacy_processing"`
	LegacyFailed int64 `json:"legacy_failed"`
	BilledQueriedBytesPerRow float64 `json:"billed_queried_bytes_per_row,omitempty"`
}

type UdfQueryBudget struct {
	QueriesPerItem *int64 `json:"queries_per_item"`
	ProviderQueries int64 `json:"provider_queries"`
	RejectedQueries int64 `json:"rejected_queries"`
	ExhaustedItems int64 `json:"exhausted_items"`
	DiscoveryQueries int64 `json:"discovery_queries"`
}

type UdfLookupRequest struct {
	WorkerID string `json:"worker_id"`
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	InputRevision int64 `json:"input_revision"`
	IncludeAttributes []string `json:"include_attributes,omitempty"`
}

type UdfLookupResponse struct {
	UdfID string `json:"udf_id"`
	Namespace string `json:"namespace"`
	ParentID string `json:"parent_id"`
	PageTwoID *string `json:"page_two_id"`
	Documents []Document `json:"documents"`
}

type UdfSpec struct {
	IndexSelector interface{} `json:"index_selector,omitempty"`
	TargetNamespaces []string `json:"target_namespaces,omitempty"`
	QueriesPerItem int64 `json:"queries_per_item,omitempty"`
	Inputs []string `json:"inputs,omitempty"`
	AttemptLimit int64 `json:"attempt_limit,omitempty"`
	AttemptRun string `json:"attempt_run,omitempty"`
	DiscoveryOnce bool `json:"discovery_once,omitempty"`
	Backfill bool `json:"backfill,omitempty"`
	Version string `json:"version,omitempty"`
	Filter interface{} `json:"filter,omitempty"`
	Worker UdfWorkerSpec `json:"worker"`
	Schedule UdfScheduleSpec `json:"schedule,omitempty"`
	Retry UdfRetrySpec `json:"retry,omitempty"`
	Triggers []UdfTrigger `json:"triggers,omitempty"`
	Invalidates []string `json:"invalidates,omitempty"`
	GroupByParent bool `json:"group_by_parent,omitempty"`
	Candidate UdfCandidateSpec `json:"candidate,omitempty"`
}

type UdfCandidateSpec struct {
	Of string `json:"of"`
	Outputs []string `json:"outputs"`
}

type UdfCandidateRequest struct {
	Version string `json:"version"`
	Outputs []string `json:"outputs"`
	Inputs []string `json:"inputs,omitempty"`
	Filter interface{} `json:"filter,omitempty"`
	Worker UdfWorkerSpec `json:"worker,omitempty"`
	TargetNamespaces []string `json:"target_namespaces,omitempty"`
}

type UdfCandidatePromoteRequest struct {
	AllowPartial bool `json:"allow_partial,omitempty"`
	Namespaces []string `json:"namespaces,omitempty"`
}

type UdfCandidatePromoteResponse struct {
	UdfID string `json:"udf_id"`
	PromotedRows int64 `json:"promoted_rows"`
	Version string `json:"version"`
}

type UdfCandidateComparison struct {
	UdfID string `json:"udf_id"`
	CandidateID string `json:"candidate_id"`
	LiveVersion string `json:"live_version"`
	CandidateVersion string `json:"candidate_version"`
	RowsCompared int64 `json:"rows_compared"`
	RowsAgreed int64 `json:"rows_agreed"`
	AgreementRate *float64 `json:"agreement_rate"`
	Truncated bool `json:"truncated"`
	PendingCount int64 `json:"pending_count"`
	ProcessingCount int64 `json:"processing_count"`
	FailedCount int64 `json:"failed_count"`
	Outputs []UdfCandidateOutputComparison `json:"outputs"`
	Disagreements []map[string]interface{} `json:"disagreements"`
}

type UdfCandidateOutputComparison struct {
	Output string `json:"output"`
	Compared int64 `json:"compared"`
	Agreed int64 `json:"agreed"`
	AgreementRate *float64 `json:"agreement_rate"`
	Confusion map[string]map[string]int64 `json:"confusion"`
}

type UdfTrigger string

type UdfWorkerSpec struct {
	Image string `json:"image,omitempty"`
	Url string `json:"url,omitempty"`
	Port int64 `json:"port,omitempty"`
	BatchSize int64 `json:"batch_size,omitempty"`
	TimeoutSeconds int64 `json:"timeout_seconds,omitempty"`
	PodSpec interface{} `json:"pod_spec,omitempty"`
}

type UdfScheduleSpec struct {
	DiscoveryIntervalSeconds int64 `json:"discovery_interval_seconds,omitempty"`
	LeaseSeconds int64 `json:"lease_seconds,omitempty"`
	MaxInFlightBatches int64 `json:"max_in_flight_batches,omitempty"`
	MaxConcurrentScans int64 `json:"max_concurrent_scans,omitempty"`
}

type UdfRetrySpec struct {
	MaxAttempts int64 `json:"max_attempts,omitempty"`
	InitialBackoffSeconds int64 `json:"initial_backoff_seconds,omitempty"`
	MaxBackoffSeconds int64 `json:"max_backoff_seconds,omitempty"`
}

type UdfDiscoverRequest struct {
	Namespaces []string `json:"namespaces,omitempty"`
	PageSize int64 `json:"page_size,omitempty"`
	MaxPages int64 `json:"max_pages,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

type UdfDiscoverResponse struct {
	UdfID string `json:"udf_id"`
	Enqueued int64 `json:"enqueued"`
	Namespaces []string `json:"namespaces"`
	PagesScanned int64 `json:"pages_scanned"`
	Complete bool `json:"complete"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type UdfClaimRequest struct {
	WorkerID string `json:"worker_id"`
	Limit int64 `json:"limit,omitempty"`
	LeaseSeconds int64 `json:"lease_seconds,omitempty"`
}

type UdfClaimedItem struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	PreparedReceipt UdfPreparedReceipt `json:"prepared_receipt,omitempty"`
	InputRevision int64 `json:"input_revision,omitempty"`
	Input map[string]interface{} `json:"input"`
	InputSnapshot bool `json:"input_snapshot,omitempty"`
	Pages []UdfClaimedPage `json:"pages,omitempty"`
}

type UdfClaimedPage struct {
	ID string `json:"id"`
	InputRevision int64 `json:"input_revision"`
	PreparedReceipt UdfPreparedReceipt `json:"prepared_receipt,omitempty"`
	Input map[string]interface{} `json:"input"`
}

type UdfPageRef struct {
	ID string `json:"id"`
	InputRevision int64 `json:"input_revision,omitempty"`
	PreparedInputRevision int64 `json:"prepared_input_revision,omitempty"`
}

type UdfPreparedReceipt struct {
	InputRevision int64 `json:"input_revision"`
	IntentDigest string `json:"intent_digest"`
	OutputDigest string `json:"output_digest"`
}

type UdfClaimResponse struct {
	UdfID string `json:"udf_id"`
	WorkerID string `json:"worker_id"`
	Items []UdfClaimedItem `json:"items"`
}

type UdfItemRef struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	Pages []UdfPageRef `json:"pages,omitempty"`
}

type UdfHeartbeatRequest struct {
	WorkerID string `json:"worker_id"`
	Items []UdfItemRef `json:"items"`
}

type UdfCompleteRequest struct {
	ReportDispositions bool `json:"report_dispositions,omitempty"`
	WorkerID string `json:"worker_id"`
	Items []UdfCompleteItem `json:"items"`
}

type UdfCompleteItem struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	PreparedInputRevision int64 `json:"prepared_input_revision,omitempty"`
	InputRevision int64 `json:"input_revision,omitempty"`
	Vector []float64 `json:"vector,omitempty"`
	Vectors [][]float64 `json:"vectors,omitempty"`
	Attributes map[string]interface{} `json:"attributes,omitempty"`
	Pages []UdfPageRef `json:"pages,omitempty"`
}

type UdfErrorKind string

type UdfFailRequest struct {
	WorkerID string `json:"worker_id"`
	Items []UdfFailItem `json:"items"`
}

type UdfFailItem struct {
	Namespace string `json:"namespace"`
	ID string `json:"id"`
	Kind UdfErrorKind `json:"kind"`
	Message string `json:"message,omitempty"`
	Pages []UdfPageRef `json:"pages,omitempty"`
}

type UdfItemsResponse struct {
	UdfID string `json:"udf_id"`
	Updated int64 `json:"updated"`
	Items []UdfCompletionOutcome `json:"items,omitempty"`
}

type UdfCompletionOutcome struct {
	Index int64 `json:"index"`
	Reason string `json:"reason,omitempty"`
	Disposition string `json:"disposition"`
}

type CostWindow string

type CostStep string

type CostBasis string

type CostTotals struct {
	TotalUsd float64 `json:"total_usd"`
	AwsUsd float64 `json:"aws_usd"`
	TurbopufferUsd float64 `json:"turbopuffer_usd"`
	CostPerQueryUsd float64 `json:"cost_per_query_usd,omitempty"`
	CostPerDocumentUsd float64 `json:"cost_per_document_usd,omitempty"`
	CostPerTibIndexedUsd float64 `json:"cost_per_tib_indexed_usd,omitempty"`
}

type CostLine struct {
	Provider string `json:"provider"`
	Service string `json:"service"`
	Basis CostBasis `json:"basis"`
	ServiceDetail string `json:"service_detail,omitempty"`
	Region string `json:"region,omitempty"`
	Site string `json:"site,omitempty"`
	RateCardVersion string `json:"rate_card_version,omitempty"`
	AmountUsd float64 `json:"amount_usd"`
	Qty float64 `json:"qty,omitempty"`
	Unit string `json:"unit,omitempty"`
	QtyBytes int64 `json:"qty_bytes,omitempty"`
	Breakdown []map[string]interface{} `json:"breakdown,omitempty"`
}

type CostRateCardStatus struct {
	TurbopufferRateCardVersion string `json:"turbopuffer_rate_card_version"`
	AwsCostSource string `json:"aws_cost_source"`
	AwsCostRefreshedAtMs int64 `json:"aws_cost_refreshed_at_ms"`
	AwsCostStale bool `json:"aws_cost_stale"`
	AwsPricingStale bool `json:"aws_pricing_stale"`
	AwsPricingRefreshedAtMs int64 `json:"aws_pricing_refreshed_at_ms"`
}

type CostSnapshot struct {
	AsOfMs int64 `json:"as_of_ms"`
	WindowSeconds int64 `json:"window_seconds"`
	Totals CostTotals `json:"totals"`
	Lines []CostLine `json:"lines"`
	RateCardStatus CostRateCardStatus `json:"rate_card_status"`
	Caveats []string `json:"caveats"`
}

type CostSample []interface{}

type CostSeries struct {
	Provider string `json:"provider,omitempty"`
	Service string `json:"service,omitempty"`
	Basis CostBasis `json:"basis,omitempty"`
	ServiceDetail string `json:"service_detail,omitempty"`
	Region string `json:"region,omitempty"`
	Site string `json:"site,omitempty"`
	RateCardVersion string `json:"rate_card_version,omitempty"`
	Label string `json:"label,omitempty"`
	Samples []CostSample `json:"samples"`
}

type CostTimeseries struct {
	WindowSeconds int64 `json:"window_seconds"`
	StepSeconds int64 `json:"step_seconds"`
	Series []CostSeries `json:"series"`
}

type AwsInstancePrice struct {
	InstanceType string `json:"instance_type"`
	Family string `json:"family"`
	Vcpu int64 `json:"vcpu"`
	MemoryGib float64 `json:"memory_gib"`
	NvmeGib float64 `json:"nvme_gib"`
	HourlyUsd float64 `json:"hourly_usd"`
}

type AwsRateCard struct {
	Role string `json:"role"`
	Region string `json:"region"`
	RefreshedAtMs int64 `json:"refreshed_at_ms"`
	TtlSeconds int64 `json:"ttl_seconds"`
	Stale bool `json:"stale"`
	Items []AwsInstancePrice `json:"items"`
}

type TurbopufferRateLine struct {
	Service string `json:"service"`
	Unit string `json:"unit"`
	Usd float64 `json:"usd"`
}

type TurbopufferRateCard struct {
	Version string `json:"version"`
	VerifiedBy string `json:"verified_by"`
	VerifiedAt string `json:"verified_at"`
	Source string `json:"source"`
	Lines []TurbopufferRateLine `json:"lines"`
}

type RateCard struct {
	Aws AwsRateCard `json:"aws"`
	Turbopuffer TurbopufferRateCard `json:"turbopuffer"`
}

type Document struct {
	ID string `json:"id"`
	Attributes map[string]interface{} `json:"attributes"`
}

type FetchDocumentsRequest struct {
	Ids []interface{} `json:"ids"`
	IncludeAttributes []string `json:"include_attributes,omitempty"`
}

type FetchDocumentsResponse struct {
	Documents []Document `json:"documents"`
	Missing []string `json:"missing"`
}

type StatusResponse struct {
	Status string `json:"status"`
	Message string `json:"message,omitempty"`
	RowsAffected int64 `json:"rows_affected,omitempty"`
	RowsUpserted int64 `json:"rows_upserted,omitempty"`
	RowsPatched int64 `json:"rows_patched,omitempty"`
	RowsDeleted int64 `json:"rows_deleted,omitempty"`
	Billing map[string]interface{} `json:"billing,omitempty"`
}

type BlobUploadSpec struct {
	Size int64 `json:"size"`
	Sha256 string `json:"sha256"`
	ContentType string `json:"content_type"`
}

type BlobUploadGrant struct {
	UploadID string `json:"upload_id"`
	UploadUrl string `json:"upload_url"`
	Method string `json:"method"`
	Headers map[string]string `json:"headers"`
	ExpiresAt int64 `json:"expires_at"`
}

type BlobPutResponse struct {
	Ref string `json:"ref"`
	Sha256 string `json:"sha256"`
	Size int64 `json:"size"`
}

type TurbopufferNamespaceSummary struct {
	ID string `json:"id"`
}

type TurbopufferNamespaceList struct {
	Namespaces []TurbopufferNamespaceSummary `json:"namespaces"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type TurbopufferSchema map[string]interface{}

type TurbopufferMetadataPatch struct {
	Pinning interface{} `json:"pinning,omitempty"`
}

type PutPipelineBulkRowsRequest struct {
	Documents []map[string]interface{} `json:"documents"`
	Schema map[string]interface{} `json:"schema,omitempty"`
	DistanceMetric string `json:"distance_metric,omitempty"`
}

type PutPipelineRowsRequest struct {
	PatchCondition interface{} `json:"patch_condition,omitempty"`
	PatchRows []map[string]interface{} `json:"patch_rows,omitempty"`
	UpsertRows []map[string]interface{} `json:"upsert_rows,omitempty"`
	Schema map[string]interface{} `json:"schema,omitempty"`
	DistanceMetric string `json:"distance_metric,omitempty"`
}

type RecordVersionOptions struct {
	Versioning map[string]interface{} `json:"versioning,omitempty"`
	VersionID string `json:"version_id,omitempty"`
}

type RecordVersionReceipt struct {
	ID string `json:"id"`
	VersionID string `json:"version_id"`
	Active bool `json:"active"`
}

type RecordVersion struct {
	ID string `json:"id"`
	VersionID string `json:"version_id"`
	Row map[string]interface{} `json:"row"`
	CreatedAt string `json:"created_at"`
}

type RecordVersionList struct {
	Versions []RecordVersion `json:"versions"`
	ActiveVersionID *string `json:"active_version_id"`
	NextCursor *string `json:"next_cursor"`
}

type RecordActivationRequest struct {
	VersionID string `json:"version_id"`
	ExpectedCurrentVersion *string `json:"expected_current_version"`
}

type RecordActivationResult struct {
	ID string `json:"id"`
	ActiveVersionID string `json:"active_version_id"`
}

type RecordActivation struct {
	Sequence int64 `json:"sequence"`
	PreviousVersionID *string `json:"previous_version_id"`
	VersionID *string `json:"version_id"`
	CreatedAt string `json:"created_at"`
}

type RecordActivationList struct {
	Activations []RecordActivation `json:"activations"`
	NextCursor *string `json:"next_cursor"`
}

type TurbopufferWriteRequest map[string]interface{}

type TurbopufferBranchFromRequest struct {
	BranchFromNamespace interface{} `json:"branch_from_namespace"`
}

type TurbopufferCopyFromRequest struct {
	CopyFromNamespace interface{} `json:"copy_from_namespace"`
}

type TurbopufferWriteResponse struct {
	Versions []RecordVersionReceipt `json:"versions,omitempty"`
	Status string `json:"status"`
	Message string `json:"message"`
	RowsAffected int64 `json:"rows_affected"`
	RowsUpserted int64 `json:"rows_upserted,omitempty"`
	RowsPatched int64 `json:"rows_patched,omitempty"`
	RowsDeleted int64 `json:"rows_deleted,omitempty"`
	RowsRemaining bool `json:"rows_remaining,omitempty"`
	UpsertedIds []interface{} `json:"upserted_ids,omitempty"`
	PatchedIds []interface{} `json:"patched_ids,omitempty"`
	DeletedIds []interface{} `json:"deleted_ids,omitempty"`
	Billing map[string]interface{} `json:"billing"`
	Performance map[string]interface{} `json:"performance,omitempty"`
}

type LatestWinnerOrder struct {
	Field string `json:"field"`
	Direction string `json:"direction"`
	Nulls string `json:"nulls"`
	CanonicalKey string `json:"canonical_key,omitempty"`
}

type LatestBy struct {
	Key []string `json:"key"`
	OrderBy []LatestWinnerOrder `json:"order_by"`
}

type LatestScanBudget struct {
	MaxRows int64 `json:"max_rows"`
	MaxBytes int64 `json:"max_bytes"`
	Consistency string `json:"consistency"`
}

type LatestRelationMetadata struct {
	Complete bool `json:"complete"`
	Consistency string `json:"consistency"`
	ReadBoundary string `json:"read_boundary"`
	SourceRows int64 `json:"source_rows"`
	SourcePages int64 `json:"source_pages"`
	SourceBytes int64 `json:"source_bytes"`
	SelectedRows int64 `json:"selected_rows"`
	MatchingRows int64 `json:"matching_rows"`
	Plan string `json:"plan"`
}

type LatestGroupDimensionField struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
}

type LatestGroupDimensionUtcDay struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
}

type LatestGroupDimensionWeekday struct {
	Kind string `json:"kind"`
}

type LatestGroupDimensionHour struct {
	Kind string `json:"kind"`
}

type LatestGroupDimensionModel struct {
	Kind string `json:"kind"`
}

type LatestGroupExpansionTimestamps struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
	Timezone string `json:"timezone"`
}

type LatestGroupExpansionModels struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
}

type LatestGroupMetricCount struct {
	Kind string `json:"kind"`
}

type LatestGroupMetricSum struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
}

type LatestGroupMetricModelSum struct {
	Kind string `json:"kind"`
	Field string `json:"field"`
}

type LatestGroupKeyNull struct {
	Type string `json:"type"`
}

type LatestGroupKeyBool struct {
	Type string `json:"type"`
	Value bool `json:"value"`
}

type LatestGroupKeyNumber struct {
	Type string `json:"type"`
	Value string `json:"value"`
}

type LatestGroupKeyString struct {
	Type string `json:"type"`
	Value string `json:"value"`
}

type LatestGroupDimension interface{}

type LatestGroupExpansion interface{}

type LatestGroupMetric interface{}

type LatestGroupedPlan struct {
	GroupBy []LatestGroupDimension `json:"group_by"`
	Expand LatestGroupExpansion `json:"expand,omitempty"`
	Metrics map[string]LatestGroupMetric `json:"metrics"`
	PageSize int64 `json:"page_size"`
	Cursor string `json:"cursor,omitempty"`
}

type LatestGroupKey interface{}

type LatestGroup struct {
	Key []LatestGroupKey `json:"key"`
	Aggregates map[string]float64 `json:"aggregates"`
}

type LatestGroupRelationBinding struct {
	Scope string `json:"scope"`
	ReadBoundary string `json:"read_boundary"`
	Complete bool `json:"complete"`
	Consistency string `json:"consistency"`
}

type LatestGroupPage struct {
	Groups []LatestGroup `json:"groups"`
	NextCursor *string `json:"next_cursor"`
	Complete bool `json:"complete"`
	TotalGroups int64 `json:"total_groups"`
	Relation LatestGroupRelationBinding `json:"relation"`
	Binding string `json:"binding"`
	SelectedRows int64 `json:"selected_rows"`
	ExpandedInstances int64 `json:"expanded_instances"`
}

type LatestRelationRequest struct {
	LatestBy LatestBy `json:"latest_by"`
	Scan LatestScanBudget `json:"scan"`
	Filters interface{} `json:"filters,omitempty"`
	AggregateBy map[string]interface{} `json:"aggregate_by"`
	Grouped map[string]LatestGroupedPlan `json:"grouped,omitempty"`
}

type LatestRelationResponse struct {
	Aggregations map[string]interface{} `json:"aggregations"`
	Relation LatestRelationMetadata `json:"relation"`
	Grouped map[string]LatestGroupPage `json:"grouped,omitempty"`
}

type TurbopufferQueryRequest map[string]interface{}

type TurbopufferQueryResponse struct {
	Relation LatestRelationMetadata `json:"relation,omitempty"`
	Rows []map[string]interface{} `json:"rows,omitempty"`
	Aggregations map[string]interface{} `json:"aggregations,omitempty"`
	AggregationGroups []map[string]interface{} `json:"aggregation_groups,omitempty"`
	Billing map[string]interface{} `json:"billing,omitempty"`
	Performance map[string]interface{} `json:"performance,omitempty"`
}

type BatchQueryRequest struct {
	Queries []TurbopufferQueryRequest `json:"queries"`
	Consistency map[string]interface{} `json:"consistency,omitempty"`
	VectorEncoding string `json:"vector_encoding,omitempty"`
}

type BatchQueryResponse struct {
	Results []TurbopufferQueryResponse `json:"results"`
	Billing map[string]interface{} `json:"billing,omitempty"`
	Performance map[string]interface{} `json:"performance,omitempty"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
}

type TurbopufferExplainQueryResponse struct {
	PlanText string `json:"plan_text,omitempty"`
}

type TurbopufferRecallRequest struct {
	Num int64 `json:"num,omitempty"`
	TopK int64 `json:"top_k,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	RankBy interface{} `json:"rank_by,omitempty"`
	IncludeGroundTruth bool `json:"include_ground_truth,omitempty"`
}

type TurbopufferRecallResponse struct {
	AvgRecall float64 `json:"avg_recall"`
	AvgExhaustiveCount float64 `json:"avg_exhaustive_count"`
	AvgAnnCount float64 `json:"avg_ann_count"`
	GroundTruth []map[string]interface{} `json:"ground_truth,omitempty"`
}

type HintCacheWarmResponse struct {
	Namespace string `json:"namespace,omitempty"`
	Turbopuffer WarmStepResponse `json:"turbopuffer,omitempty"`
	Documents WarmDocumentsResponse `json:"documents,omitempty"`
	Snapshots WarmSnapshotsResponse `json:"snapshots,omitempty"`
	Blobs WarmBlobsResponse `json:"blobs,omitempty"`
}

type JobStatus string

type SnapshotSource string

type ScanSource string

type ScanCountSource string

type ScanMode string

type ScanCountServedBy string

type CreateSnapshotRequest struct {
	Field string `json:"field"`
	Source SnapshotSource `json:"source,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	PageSize int64 `json:"page_size,omitempty"`
}

type SnapshotPolicy struct {
	FacetFields []string `json:"facetFields,omitempty"`
	Interval string `json:"interval,omitempty"`
	Retention string `json:"retention,omitempty"`
}

type CreateCheckpointRequest struct {
	Label string `json:"label"`
}

type Checkpoint struct {
	Namespace string `json:"namespace"`
	Label string `json:"label"`
	WatermarkMs int64 `json:"watermark_ms"`
	Sha string `json:"sha"`
	RowCount int64 `json:"row_count"`
}

type CheckpointList struct {
	Checkpoints []Checkpoint `json:"checkpoints"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type CreateScanRequest struct {
	Source ScanCountSource `json:"source,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	AsOf int64 `json:"as_of,omitempty"`
	Between []int64 `json:"between,omitempty"`
	Fts FtsScan `json:"fts,omitempty"`
	HybridText HybridTextScan `json:"hybrid_text,omitempty"`
	Ann AnnScan `json:"ann,omitempty"`
	Mode ScanMode `json:"mode,omitempty"`
	Field string `json:"field,omitempty"`
	Exhaustive bool `json:"exhaustive,omitempty"`
	Threads int64 `json:"threads,omitempty"`
	PageSize int64 `json:"page_size,omitempty"`
	TimeoutSeconds int64 `json:"timeout_seconds,omitempty"`
}

type FtsScan struct {
	Field string `json:"field"`
	Query string `json:"query"`
}

type HybridTextScan struct {
	Field string `json:"field"`
	Query string `json:"query"`
	Fuzziness interface{} `json:"fuzziness,omitempty"`
}

type AnnScan struct {
	Vector []float64 `json:"vector"`
	Field string `json:"field,omitempty"`
	Radius float64 `json:"radius"`
}

type WarmStepStatus string

type WarmStepResponse struct {
	Enabled bool `json:"enabled"`
	Status WarmStepStatus `json:"status"`
}

type WarmDocumentsResponse struct {
	Enabled bool `json:"enabled"`
	Status WarmStepStatus `json:"status"`
	Job WarmJob `json:"job,omitempty"`
}

type WarmSnapshotsResponse struct {
	Enabled bool `json:"enabled"`
	Status WarmStepStatus `json:"status"`
	Key string `json:"key,omitempty"`
	WatermarkMs int64 `json:"watermark_ms,omitempty"`
	Sha string `json:"sha,omitempty"`
}

type WarmBlobsResponse struct {
	Enabled bool `json:"enabled"`
	Status WarmStepStatus `json:"status"`
	Attributes []string `json:"attributes,omitempty"`
	BudgetBytes int64 `json:"budget_bytes,omitempty"`
	DocumentsScanned int64 `json:"documents_scanned"`
	RefsSeen int64 `json:"refs_seen"`
	Objects int64 `json:"objects"`
	Bytes int64 `json:"bytes"`
	Missing int64 `json:"missing"`
	InvalidRefs int64 `json:"invalid_refs"`
	BudgetExhausted bool `json:"budget_exhausted"`
}

type WarmCacheResponse struct {
	Namespace string `json:"namespace"`
	Turbopuffer WarmStepResponse `json:"turbopuffer"`
	Documents WarmDocumentsResponse `json:"documents"`
	Snapshots WarmSnapshotsResponse `json:"snapshots"`
	Blobs WarmBlobsResponse `json:"blobs"`
}

type JobBase struct {
	ID string `json:"id"`
	Namespace string `json:"namespace"`
	Status JobStatus `json:"status"`
	Progress float64 `json:"progress"`
	DocumentsScanned int64 `json:"documents_scanned"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	CreatedAt string `json:"created_at"`
	CompletedAt string `json:"completed_at,omitempty"`
	Error string `json:"error,omitempty"`
}

type SnapshotJob struct {
	ID string `json:"id"`
	Namespace string `json:"namespace"`
	Status JobStatus `json:"status"`
	Progress float64 `json:"progress"`
	DocumentsScanned int64 `json:"documents_scanned"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	CreatedAt string `json:"created_at"`
	CompletedAt string `json:"completed_at,omitempty"`
	Error string `json:"error,omitempty"`
	Field string `json:"field"`
	Source SnapshotSource `json:"source"`
	EffectiveSource SnapshotSource `json:"effective_source,omitempty"`
	Sha string `json:"sha,omitempty"`
}

type SnapshotJobList struct {
	SnapshotJobs []SnapshotJob `json:"snapshot_jobs"`
}

type WarmJob struct {
	ID string `json:"id"`
	Namespace string `json:"namespace"`
	Status JobStatus `json:"status"`
	Progress float64 `json:"progress"`
	DocumentsScanned int64 `json:"documents_scanned"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	CreatedAt string `json:"created_at"`
	CompletedAt string `json:"completed_at,omitempty"`
	Error string `json:"error,omitempty"`
}

type WarmJobList struct {
	WarmJobs []WarmJob `json:"warm_jobs"`
}

type ScanJob struct {
	ID string `json:"id"`
	Namespace string `json:"namespace"`
	Status JobStatus `json:"status"`
	Progress float64 `json:"progress"`
	DocumentsScanned int64 `json:"documents_scanned"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	CreatedAt string `json:"created_at"`
	CompletedAt string `json:"completed_at,omitempty"`
	Error string `json:"error,omitempty"`
	Mode ScanMode `json:"mode"`
	Field string `json:"field,omitempty"`
	Source ScanSource `json:"source"`
	EffectiveSource ScanSource `json:"effective_source,omitempty"`
	UniqueValues int64 `json:"unique_values,omitempty"`
	Truncated bool `json:"truncated,omitempty"`
	Bounded bool `json:"bounded,omitempty"`
	Approximate bool `json:"approximate,omitempty"`
	SnapshotSha string `json:"snapshot_sha,omitempty"`
	WatermarkMs int64 `json:"watermark_ms,omitempty"`
	Threads int64 `json:"threads,omitempty"`
}

type ScanJobList struct {
	Scans []ScanJob `json:"scans"`
}

type ScanValue struct {
	V string `json:"v"`
	N int64 `json:"n"`
}

type ScanValuesResponse struct {
	Values []ScanValue `json:"values"`
	Total int64 `json:"total"`
	Truncated bool `json:"truncated"`
}

type ScanIdsResponse struct {
	Ids []string `json:"ids"`
	Total int64 `json:"total"`
}

type ScanCountResponse struct {
	Count int64 `json:"count"`
	ServedBy ScanCountServedBy `json:"served_by"`
	SnapshotSha string `json:"snapshot_sha,omitempty"`
	WatermarkMs int64 `json:"watermark_ms,omitempty"`
	Bounded bool `json:"bounded,omitempty"`
	TimedOut bool `json:"timed_out,omitempty"`
	ShardsSaturated int64 `json:"shards_saturated,omitempty"`
	ShardsTotal int64 `json:"shards_total,omitempty"`
	Approximate bool `json:"approximate,omitempty"`
	Threads int64 `json:"threads,omitempty"`
	ElapsedMs int64 `json:"elapsed_ms"`
}

type NamespaceList struct {
	Namespaces []NamespaceListEntry `json:"namespaces"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type NamespaceListEntry struct {
	Name string `json:"name"`
	Title string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	RowCount int64 `json:"row_count,omitempty"`
	SizeBytes int64 `json:"size_bytes,omitempty"`
	StableAsOfMs int64 `json:"stable_as_of_ms,omitempty"`
	IsStable bool `json:"is_stable,omitempty"`
	SchemaSummary NamespaceSchemaSummary `json:"schema_summary,omitempty"`
	Index IndexState `json:"index,omitempty"`
	CacheState NamespaceCacheState `json:"cache_state,omitempty"`
	LastWriteMs int64 `json:"last_write_ms,omitempty"`
	Shadow bool `json:"shadow,omitempty"`
	Labels map[string]string `json:"labels,omitempty"`
	MetadataError string `json:"metadata_error,omitempty"`
}

type NamespaceSchemaSummary struct {
	VectorDim int64 `json:"vector_dim,omitempty"`
	Fields []string `json:"fields,omitempty"`
}

type IndexState struct {
	Status string `json:"status,omitempty"`
	UnindexedBytes int64 `json:"unindexed_bytes,omitempty"`
}

type NamespaceCacheState struct {
	State string `json:"state"`
	WarmedThroughMs int64 `json:"warmed_through_ms,omitempty"`
	WarmInflight bool `json:"warm_inflight"`
}

type NamespaceMetadata struct {
	ID string `json:"id"`
	Schema map[string]interface{} `json:"schema"`
	ApproxLogicalBytes int64 `json:"approx_logical_bytes"`
	ApproxRowCount int64 `json:"approx_row_count"`
	CreatedAt string `json:"created_at"`
	LastWriteAt string `json:"last_write_at,omitempty"`
	UpdatedAt string `json:"updated_at"`
	Config map[string]interface{} `json:"config,omitempty"`
	Index IndexState `json:"index,omitempty"`
	Layer NamespaceMetadataLayer `json:"layer,omitempty"`
}

type NamespaceFieldStats struct {
	AsOf int64 `json:"as_of,omitempty"`
	Rows int64 `json:"rows,omitempty"`
	Fields map[string]FieldStat `json:"fields,omitempty"`
	Untracked []string `json:"untracked,omitempty"`
}

type FieldStat struct {
	Missing int64 `json:"missing"`
	Distinct map[string]interface{} `json:"distinct"`
	Min float64 `json:"min,omitempty"`
	Max float64 `json:"max,omitempty"`
	Top []map[string]interface{} `json:"top,omitempty"`
	State string `json:"state"`
	ApproximateSince int64 `json:"approximate_since,omitempty"`
}

type NamespaceSyncHealth struct {
	LastSuccessAt *string `json:"last_success_at"`
	LastAttemptAt string `json:"last_attempt_at"`
	LastStatus string `json:"last_status"`
	RowsSeen int64 `json:"rows_seen"`
	SourceKind string `json:"source_kind"`
	Pipeline string `json:"pipeline"`
}

type NamespaceIndexing struct {
	Lexical LexicalIndexing `json:"lexical"`
	Vector VectorIndexing `json:"vector"`
}

type LexicalIndexing struct {
	Status string `json:"status"`
	ActiveInverters int64 `json:"active_inverters"`
	UncommittedSegments int64 `json:"uncommitted_segments"`
	PendingMerges int64 `json:"pending_merges"`
	RetainedDeleteBytes int64 `json:"retained_delete_bytes"`
}

type VectorIndexing struct {
	Status string `json:"status"`
	BuildsInFlight int64 `json:"builds_in_flight"`
	UnindexedDocs *int64 `json:"unindexed_docs"`
}

type NamespaceMetadataLayer struct {
	Indexing NamespaceIndexing `json:"indexing,omitempty"`
	Sync NamespaceSyncHealth `json:"sync,omitempty"`
	Title string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	FieldStats NamespaceFieldStats `json:"field_stats,omitempty"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	IsStable bool `json:"is_stable,omitempty"`
	Indexed bool `json:"indexed,omitempty"`
	IndexLagRows int64 `json:"index_lag_rows,omitempty"`
	SchemaVersion int64 `json:"schema_version,omitempty"`
	InitState string `json:"init_state,omitempty"`
	InitLagRows int64 `json:"init_lag_rows,omitempty"`
	ShardCount int64 `json:"shard_count,omitempty"`
	ShardState string `json:"shard_state,omitempty"`
	ShardLagRows int64 `json:"shard_lag_rows,omitempty"`
	ScatterGatherActive bool `json:"scatter_gather_active,omitempty"`
}

type InitNamespaceRequest struct {
	SchemaVersion int64 `json:"schema_version,omitempty"`
	ShardCount int64 `json:"shard_count,omitempty"`
}

type InitNamespaceResponse struct {
	Namespace string `json:"namespace"`
	Layer NamespaceMetadataLayer `json:"layer"`
}

type QueryRequest struct {
	Vector []float64 `json:"vector,omitempty"`
	NearestToID []string `json:"nearest_to_id,omitempty"`
	TopK int64 `json:"top_k,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	AsOf int64 `json:"as_of,omitempty"`
	Between []int64 `json:"between,omitempty"`
	IncludeAttributes interface{} `json:"include_attributes,omitempty"`
	Collapse CollapseRequest `json:"collapse,omitempty"`
	IncludeLegBreakdown bool `json:"include_leg_breakdown,omitempty"`
	Cursor string `json:"cursor,omitempty"`
	RankBy []interface{} `json:"rank_by,omitempty"`
}

type FederatedQueryRequest struct {
	Vector []float64 `json:"vector,omitempty"`
	NearestToID []string `json:"nearest_to_id,omitempty"`
	TopK int64 `json:"top_k,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	AsOf int64 `json:"as_of,omitempty"`
	Between []int64 `json:"between,omitempty"`
	IncludeAttributes interface{} `json:"include_attributes,omitempty"`
	Collapse CollapseRequest `json:"collapse,omitempty"`
	IncludeLegBreakdown bool `json:"include_leg_breakdown,omitempty"`
	Cursor string `json:"cursor,omitempty"`
	RankBy []interface{} `json:"rank_by,omitempty"`
	Namespaces []string `json:"namespaces,omitempty"`
	Strict bool `json:"strict,omitempty"`
	Fusion FederatedFusionOptions `json:"fusion,omitempty"`
}

type FederatedFusionOptions struct {
	PerNamespaceLimit int64 `json:"per_namespace_limit,omitempty"`
	RankConstant int64 `json:"rank_constant,omitempty"`
}

type AgentQueryRequest struct {
	Query string `json:"query"`
	Vector []float64 `json:"vector,omitempty"`
	TopK int64 `json:"top_k,omitempty"`
}

type AgentQueryResponse struct {
	Rows []map[string]interface{} `json:"rows"`
	Merge map[string]interface{} `json:"merge"`
	Routing RoutingEcho `json:"routing,omitempty"`
	Hybrid HybridEcho `json:"hybrid,omitempty"`
	Namespaces []FederatedNamespaceResult `json:"namespaces"`
	Errors []FederatedNamespaceError `json:"errors,omitempty"`
	Agent AgentEcho `json:"agent,omitempty"`
}

type AgentEcho struct {
	Turns string `json:"turns"`
	DeadlineHit bool `json:"deadlineHit"`
	RecallDepth int64 `json:"recallDepth"`
	RelevanceWeight float64 `json:"relevanceWeight"`
	Queries []map[string]interface{} `json:"queries"`
	Trace string `json:"trace,omitempty"`
}

type FederatedQueryResponse struct {
	Rows []map[string]interface{} `json:"rows"`
	Merge map[string]interface{} `json:"merge"`
	Routing RoutingEcho `json:"routing,omitempty"`
	Hybrid HybridEcho `json:"hybrid,omitempty"`
	Namespaces []FederatedNamespaceResult `json:"namespaces"`
	Errors []FederatedNamespaceError `json:"errors,omitempty"`
}

type FederatedNamespaceResult struct {
	Namespace string `json:"namespace"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	Matched int64 `json:"matched"`
}

type FederatedNamespaceError struct {
	Namespace string `json:"namespace"`
	Error string `json:"error"`
}

type HybridEcho struct {
	Tokens []string `json:"tokens"`
	TokensDropped int64 `json:"tokens_dropped"`
	Fuzziness interface{} `json:"fuzziness"`
	RankConstant int64 `json:"rank_constant"`
	Legs int64 `json:"legs"`
	PerLegLimit int64 `json:"per_leg_limit"`
	Surfaced bool `json:"surfaced,omitempty"`
	Threads int64 `json:"threads,omitempty"`
}

type RoutingEcho struct {
	Route string `json:"route"`
	Policy string `json:"policy"`
	Tokens int64 `json:"tokens"`
	Executed bool `json:"executed"`
}

type QueryResponse struct {
	Rows []map[string]interface{} `json:"rows"`
	Aggregations map[string]interface{} `json:"aggregations,omitempty"`
	AggregationGroups []map[string]interface{} `json:"aggregation_groups,omitempty"`
	Billing map[string]interface{} `json:"billing,omitempty"`
	Performance map[string]interface{} `json:"performance,omitempty"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	NextCursor string `json:"next_cursor,omitempty"`
	Hybrid HybridEcho `json:"hybrid,omitempty"`
	Routing RoutingEcho `json:"routing,omitempty"`
	Groups []CollapseGroup `json:"groups,omitempty"`
	Collapse map[string]interface{} `json:"collapse,omitempty"`
}

type CollapseRequest struct {
	By interface{} `json:"by"`
	Expansion int64 `json:"expansion,omitempty"`
	Missing interface{} `json:"missing,omitempty"`
}

type CollapseGroup struct {
	Key interface{} `json:"key"`
	By *string `json:"by"`
	Rows []map[string]interface{} `json:"rows"`
}

type SearchRequest struct {
	Query string `json:"query"`
	TopK int64 `json:"top_k,omitempty"`
	Filters interface{} `json:"filters,omitempty"`
	IncludeAttributes interface{} `json:"include_attributes,omitempty"`
	Pool int64 `json:"pool,omitempty"`
	Embed SearchEmbedOptions `json:"embed,omitempty"`
	Text SearchTextOptions `json:"text,omitempty"`
	Rerank interface{} `json:"rerank,omitempty"`
	Explain bool `json:"explain,omitempty"`
	Collapse CollapseRequest `json:"collapse,omitempty"`
}

type SearchEmbedOptions struct {
	Attribute string `json:"attribute,omitempty"`
}

type SearchTextOptions struct {
	Fuzziness interface{} `json:"fuzziness,omitempty"`
	Stopwords interface{} `json:"stopwords,omitempty"`
}

type SearchRerankOptions struct {
	Provider string `json:"provider,omitempty"`
	Threshold float64 `json:"threshold,omitempty"`
	Attributes []string `json:"attributes,omitempty"`
	DocsPerCall int64 `json:"docs_per_call,omitempty"`
	MaxChars int64 `json:"max_chars,omitempty"`
	Question string `json:"question,omitempty"`
	Required bool `json:"required,omitempty"`
}

type SearchResponse struct {
	Rows []SearchRow `json:"rows"`
	Groups []SearchCollapseGroup `json:"groups,omitempty"`
	Collapse map[string]interface{} `json:"collapse,omitempty"`
	Routing SearchRoutingEcho `json:"routing"`
	Plan SearchPlanEcho `json:"plan"`
	Hybrid SearchHybridEcho `json:"hybrid"`
	Rerank SearchRerankEcho `json:"rerank"`
	Performance SearchPerformance `json:"performance"`
}

type SearchCollapseGroup struct {
	Key interface{} `json:"key"`
	By *string `json:"by"`
	Rows []SearchRow `json:"rows"`
}

type SearchRow struct {
	ID interface{} `json:"id"`
	Score float64 `json:"score"`
	Attributes map[string]interface{} `json:"attributes"`
	Explain SearchRowExplain `json:"explain,omitempty"`
}

type SearchRowExplain struct {
	Features SearchL1Features `json:"features"`
	Contributions SearchL1Features `json:"contributions"`
	L1Score float64 `json:"l1_score"`
	Legs []map[string]interface{} `json:"legs"`
}

type SearchL1Features struct {
	RrfSum float64 `json:"rrf_sum"`
	FetchCount30d float64 `json:"fetch_count_30d,omitempty"`
	AgeSeconds float64 `json:"age_seconds,omitempty"`
}

type SearchRoutingEcho struct {
	Route string `json:"route"`
	Policy string `json:"policy"`
	Tokens int64 `json:"tokens"`
	Executed bool `json:"executed"`
	Advisory bool `json:"advisory"`
}

type SearchPlanEcho struct {
	Executed bool `json:"executed"`
	Reason string `json:"reason,omitempty"`
}

type SearchHybridEcho struct {
	Tokens []string `json:"tokens"`
	TokensDropped int64 `json:"tokens_dropped"`
	Stopwords interface{} `json:"stopwords"`
	StopwordsDropped []string `json:"stopwords_dropped"`
	Fuzziness interface{} `json:"fuzziness"`
	FuzzinessClamped bool `json:"fuzziness_clamped,omitempty"`
	RankConstant int64 `json:"rank_constant"`
	PerLegLimit int64 `json:"per_leg_limit"`
	Legs []SearchLegEcho `json:"legs"`
	DroppedLegs int64 `json:"dropped_legs"`
	Threads int64 `json:"threads,omitempty"`
	Surfaced bool `json:"surfaced"`
}

type SearchLegEcho struct {
	Label string `json:"label"`
	Kind string `json:"kind"`
	Attribute string `json:"attribute,omitempty"`
	Rows int64 `json:"rows"`
}

type SearchRerankEcho struct {
	Provider string `json:"provider"`
	Model string `json:"model,omitempty"`
	Question string `json:"question"`
	Executed bool `json:"executed"`
	Reason string `json:"reason,omitempty"`
	Pool int64 `json:"pool"`
	Calls int64 `json:"calls"`
	DocsPerCall int64 `json:"docs_per_call"`
	Threshold float64 `json:"threshold"`
	Pruned int64 `json:"pruned"`
	InputTokens int64 `json:"input_tokens"`
	LatencyMs int64 `json:"latency_ms"`
}

type SearchPerformance struct {
	EmbeddingTokens float64 `json:"embedding_tokens,omitempty"`
	EmbeddingMs float64 `json:"embedding_ms,omitempty"`
	LegsMs int64 `json:"legs_ms"`
	FuseMs int64 `json:"fuse_ms"`
	L1Ms int64 `json:"l1_ms"`
	RerankMs int64 `json:"rerank_ms"`
	TotalMs int64 `json:"total_ms"`
}

type ArchiveExportRequest struct {
	Namespace string `json:"namespace"`
	Store string `json:"store,omitempty"`
	DistanceMetric string `json:"distanceMetric,omitempty"`
	Resume string `json:"resume,omitempty"`
}

type ArchiveRestoreRequest struct {
	Namespace string `json:"namespace"`
	Store string `json:"store,omitempty"`
}

type ArchiveRunPhase struct {
	Name string `json:"name"`
	Seconds float64 `json:"seconds"`
	Detail map[string]interface{} `json:"detail,omitempty"`
}

type ArchiveRun struct {
	ID string `json:"id"`
	Kind string `json:"kind"`
	Namespace string `json:"namespace"`
	Store string `json:"store"`
	State string `json:"state"`
	StartedAt string `json:"startedAt"`
	HeartbeatAt string `json:"heartbeatAt,omitempty"`
	FinishedAt string `json:"finishedAt,omitempty"`
	Error string `json:"error,omitempty"`
	Phases []ArchiveRunPhase `json:"phases,omitempty"`
	Rows int64 `json:"rows,omitempty"`
	Checkpoint map[string]interface{} `json:"checkpoint,omitempty"`
	Result map[string]interface{} `json:"result,omitempty"`
}

type ArchiveTable struct {
	Format string `json:"format"`
	Location string `json:"location"`
	MetadataVersion int64 `json:"metadataVersion"`
	SnapshotID int64 `json:"snapshotId"`
	CompactedSeq int64 `json:"compactedSeq"`
	RowCount int64 `json:"rowCount"`
	LogicalBytes int64 `json:"logicalBytes"`
}

type ArchiveEngine struct {
	Store string `json:"store"`
	Kind string `json:"kind"`
	EngineVersion string `json:"engineVersion"`
	AppliedSeq int64 `json:"appliedSeq"`
	LoadedAt string `json:"loadedAt"`
	LoadedFromSnapshot int64 `json:"loadedFromSnapshot"`
}

type ArchiveManifestSummary struct {
	FormatVersion int64 `json:"formatVersion"`
	Incarnation string `json:"incarnation"`
	CreatedAt string `json:"createdAt"`
	Mode string `json:"mode"`
	SchemaVersion int64 `json:"schemaVersion"`
	Attributes int64 `json:"attributes"`
	Vectors map[string]interface{} `json:"vectors"`
	Table ArchiveTable `json:"table,omitempty"`
	Engines []ArchiveEngine `json:"engines"`
	DeletedAt string `json:"deletedAt,omitempty"`
}

type ArchiveNamespace struct {
	Namespace string `json:"namespace"`
	Archived bool `json:"archived"`
	ManifestUrl string `json:"manifestUrl"`
	Manifest ArchiveManifestSummary `json:"manifest,omitempty"`
	Runs []ArchiveRun `json:"runs"`
}

type ArchiveLicenseRequired struct {
	Error string `json:"error"`
	Feature string `json:"feature"`
	RenewalUrl string `json:"renewal_url,omitempty"`
}

type Error struct {
	Reason string `json:"reason,omitempty"`
	Disposition string `json:"disposition,omitempty"`
	Error string `json:"error"`
	Message string `json:"message"`
	UpstreamStatus int64 `json:"upstream_status,omitempty"`
	UpstreamCategory string `json:"upstream_category,omitempty"`
	Retryable bool `json:"retryable,omitempty"`
	Feature string `json:"feature,omitempty"`
}

type SnapshotHistoryEntry struct {
	WatermarkMs int64 `json:"watermark_ms"`
	Sha string `json:"sha"`
	Tags []string `json:"tags,omitempty"`
}

type SnapshotBody struct {
	Namespace string `json:"namespace"`
	WatermarkMs int64 `json:"watermark_ms"`
	Sha string `json:"sha"`
	RowCount int64 `json:"row_count,omitempty"`
	Fields []SnapshotField `json:"fields"`
	FieldsSkipped []SnapshotFieldSkipped `json:"fields_skipped"`
}

type SnapshotField struct {
	Name string `json:"name"`
	Values []SnapshotValueCount `json:"values"`
}

type SnapshotSkipReason string

type SnapshotFieldSkipped struct {
	Name string `json:"name"`
	Reason SnapshotSkipReason `json:"reason"`
	DistinctObserved int64 `json:"distinct_observed"`
	Cap int64 `json:"cap"`
}

type SnapshotValueCount struct {
	V string `json:"v"`
	N int64 `json:"n"`
}

type SnapshotActivityEvent struct {
	TsMs int64 `json:"ts_ms"`
	Namespace string `json:"namespace"`
	Sha string `json:"sha"`
}

type SnapshotActivityList struct {
	Events []SnapshotActivityEvent `json:"events"`
	NextCursor string `json:"next_cursor,omitempty"`
	Truncated bool `json:"truncated,omitempty"`
}

type MetricKind string

type MetricFamily string

type MetricAlert struct {
	Summary string `json:"summary"`
	Expr string `json:"expr"`
	For string `json:"for"`
}

type MetricCatalogEntry struct {
	Name string `json:"name"`
	Kind MetricKind `json:"kind"`
	Family MetricFamily `json:"family"`
	Labels []string `json:"labels"`
	Description string `json:"description"`
	ExamplePromql string `json:"example_promql"`
	Alert MetricAlert `json:"alert,omitempty"`
}

type MetricCatalog struct {
	Version string `json:"version"`
	Entries []MetricCatalogEntry `json:"entries"`
}

type PrometheusResponse map[string]interface{}

type SearchHistoryEntry struct {
	Timestamp string `json:"timestamp"`
	TimestampNanos int64 `json:"timestamp_nanos"`
	Namespace string `json:"namespace"`
	TraceID string `json:"trace_id,omitempty"`
	RawQuery string `json:"raw_query,omitempty"`
	StableAsOf int64 `json:"stable_as_of,omitempty"`
	Query map[string]interface{} `json:"query"`
	TopResultIds []string `json:"top_result_ids"`
	Tags []string `json:"tags"`
}

type SearchHistoryListResponse struct {
	Entries []SearchHistoryEntry `json:"entries"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type ClickstreamEvent struct {
	Timestamp string `json:"timestamp"`
	TimestampNanos int64 `json:"timestamp_nanos"`
	TraceID string `json:"trace_id"`
	Namespace string `json:"namespace"`
	DocID string `json:"doc_id"`
	Tags []string `json:"tags"`
	Source string `json:"source"`
	ServedFrom string `json:"served_from"`
}

type ClickstreamListResponse struct {
	Events []ClickstreamEvent `json:"events"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type KubernetesCondition map[string]interface{}

type SecretKeyRef struct {
	Name string `json:"name"`
	Key string `json:"key"`
}

type CapabilitySupport string

type CapabilityCoverage struct {
	Support CapabilitySupport `json:"support"`
	Note string `json:"note"`
}

type CapabilitiesStore struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

type CapabilityFeature struct {
	ID string `json:"id"`
	Label string `json:"label"`
	Page string `json:"page"`
	Support CapabilitySupport `json:"support"`
	Note string `json:"note"`
}

type CapabilityHybridRoute struct {
	Route string `json:"route"`
	Feature string `json:"feature"`
	Support CapabilitySupport `json:"support"`
	Note string `json:"note"`
}

type CapabilitySchemaLimits struct {
	Embed CapabilityCoverage `json:"embed"`
	MaxGatewayEmbedAttributes *int64 `json:"max_gateway_embed_attributes"`
	MaxFullTextSearchFields *int64 `json:"max_full_text_search_fields"`
	MaxVectorFields *int64 `json:"max_vector_fields"`
}

type CapabilitiesReport struct {
	Store CapabilitiesStore `json:"store"`
	Declared bool `json:"declared"`
	Features []CapabilityFeature `json:"features"`
	HybridRoutes []CapabilityHybridRoute `json:"hybrid_routes"`
	SchemaLimits CapabilitySchemaLimits `json:"schema_limits"`
}

type VectorStoreEndpoint struct {
	Url string `json:"url"`
	Region string `json:"region"`
}

type VectorStoreTurbopuffer struct {
	OrgID string `json:"orgId"`
}

type VectorStoreCredential struct {
	SecretRef SecretKeyRef `json:"secretRef"`
}

type VectorStoreInboundAuth struct {
	Mode string `json:"mode,omitempty"`
}

type VectorStoreStatus struct {
	Reachable bool `json:"reachable,omitempty"`
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	Conditions []KubernetesCondition `json:"conditions"`
}

type VectorStore struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	Default bool `json:"default"`
	Endpoint VectorStoreEndpoint `json:"endpoint"`
	Turbopuffer VectorStoreTurbopuffer `json:"turbopuffer,omitempty"`
	Credential VectorStoreCredential `json:"credential"`
	InboundAuth VectorStoreInboundAuth `json:"inboundAuth,omitempty"`
	Status VectorStoreStatus `json:"status"`
	TurbopufferUrl string `json:"turbopufferUrl,omitempty"`
}

type VectorStoreList struct {
	Vectorstores []VectorStore `json:"vectorstores"`
}

type WarehouseSecretRef struct {
	Name string `json:"name"`
}

type GitContext struct {
	WorkspaceID string `json:"workspace_id"`
	RepoID string `json:"repo_id"`
	HostID string `json:"host_id"`
	WorktreeID string `json:"worktree_id"`
}

type GitFile struct {
	Path string `json:"path"`
	ContentHash string `json:"content_hash"`
	Content string `json:"content"`
	Dirty bool `json:"dirty"`
}

type GitSnapshotRequest struct {
	Version int64 `json:"version"`
	Context GitContext `json:"context"`
	Generation int64 `json:"generation"`
	BaseSha string `json:"base_sha"`
	Branch string `json:"branch,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	ObservedAt int64 `json:"observed_at"`
	ExpiresAt int64 `json:"expires_at"`
	Complete bool `json:"complete"`
	RefKind string `json:"ref_kind,omitempty"`
	Withdraw bool `json:"withdraw,omitempty"`
	Files []GitFile `json:"files"`
}

type GitRevision struct {
	Branch string `json:"branch,omitempty"`
	BaseSha string `json:"base_sha"`
	Files []GitFile `json:"files"`
}

type GitRevisionSet struct {
	Version int64 `json:"version"`
	Namespace string `json:"namespace"`
	Context GitContext `json:"context"`
	Generation int64 `json:"generation"`
	ObservedAt int64 `json:"observed_at"`
	ExpiresAt int64 `json:"expires_at"`
	Complete bool `json:"complete"`
	Revisions []GitRevision `json:"revisions"`
}

type GitSnapshotResponse struct {
	Version int64 `json:"version"`
	Generation int64 `json:"generation"`
	AcceptedFiles int64 `json:"accepted_files"`
}

type GitSearchRequest struct {
	Version int64 `json:"version"`
	Context GitContext `json:"context"`
	Query string `json:"query"`
	Scope string `json:"scope,omitempty"`
	Mode string `json:"mode,omitempty"`
	TopK int64 `json:"top_k,omitempty"`
	Branch string `json:"branch,omitempty"`
	Commit string `json:"commit,omitempty"`
	History bool `json:"history,omitempty"`
	PathPrefix string `json:"path_prefix,omitempty"`
	RepoID string `json:"repo_id,omitempty"`
	HostID string `json:"host_id,omitempty"`
	WorktreeID string `json:"worktree_id,omitempty"`
	SessionID string `json:"session_id,omitempty"`
}

type GitVersion struct {
	Path string `json:"path"`
	WorkspaceID string `json:"workspace_id"`
	RepoID string `json:"repo_id"`
	HostID string `json:"host_id"`
	WorktreeID string `json:"worktree_id"`
	BaseSha string `json:"base_sha"`
	Branch *string `json:"branch"`
	SessionID *string `json:"session_id"`
	Dirty bool `json:"dirty"`
	ObservedAt int64 `json:"observed_at"`
	Availability string `json:"availability"`
	RefKind string `json:"ref_kind"`
}

type GitSearchHit struct {
	Score float64 `json:"score"`
	Path string `json:"path"`
	Symbol *string `json:"symbol"`
	StartLine int64 `json:"start_line"`
	EndLine int64 `json:"end_line"`
	Content string `json:"content"`
	Versions []GitVersion `json:"versions"`
}

type GitSearchResponse struct {
	Version int64 `json:"version"`
	Results []GitSearchHit `json:"results"`
	VersionsComplete bool `json:"versions_complete"`
}

type GitError struct {
	Error string `json:"error"`
}

type WarehousePool struct {
	Size int64 `json:"size"`
	Timeout string `json:"timeout"`
}

type SnowflakeWarehouse struct {
	Account string `json:"account"`
	User string `json:"user"`
	Role string `json:"role,omitempty"`
	Warehouse string `json:"warehouse"`
	KeyPairSecretRef WarehouseSecretRef `json:"keyPairSecretRef"`
	Pool WarehousePool `json:"pool,omitempty"`
}

type RestWarehouse struct {
	BaseUrl string `json:"baseUrl"`
	Auth RestWarehouseAuth `json:"auth,omitempty"`
	RateLimit RestWarehouseRateLimit `json:"rateLimit,omitempty"`
	Verify RestWarehouseVerify `json:"verify"`
}

type RestWarehouseAuth struct {
	In string `json:"in"`
	Name string `json:"name"`
	SecretRef WarehouseSecretRef `json:"secretRef,omitempty"`
	Prefix string `json:"prefix,omitempty"`
	Login RestWarehouseLogin `json:"login,omitempty"`
}

type RestWarehouseLogin struct {
	Path string `json:"path"`
	Body map[string]interface{} `json:"body"`
	SecretRef WarehouseSecretRef `json:"secretRef"`
	TokenPath string `json:"tokenPath"`
	ExpiresInPath string `json:"expiresInPath,omitempty"`
	Refresh RestWarehouseRefresh `json:"refresh,omitempty"`
}

type RestWarehouseRefresh struct {
	Path string `json:"path"`
	Body map[string]interface{} `json:"body"`
}

type RestWarehouseRateLimit struct {
	RequestsPerSecond float64 `json:"requestsPerSecond"`
}

type RestWarehouseVerify struct {
	Path string `json:"path"`
	Query map[string]string `json:"query,omitempty"`
}

type WarehousePhase string

type WarehouseConsumers struct {
	Pipelines int64 `json:"pipelines"`
	ApiKeys int64 `json:"apiKeys"`
}

type WarehouseStatus struct {
	Phase WarehousePhase `json:"phase,omitempty"`
	VerifiedAt string `json:"verifiedAt,omitempty"`
	FailureReason string `json:"failureReason,omitempty"`
	Consumers WarehouseConsumers `json:"consumers"`
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	Conditions []KubernetesCondition `json:"conditions"`
}

type Warehouse struct {
	Name string `json:"name"`
	Namespace string `json:"namespace"`
	Kind string `json:"kind"`
	Snowflake SnowflakeWarehouse `json:"snowflake,omitempty"`
	Rest RestWarehouse `json:"rest,omitempty"`
	VerifyInterval string `json:"verifyInterval"`
	Status WarehouseStatus `json:"status"`
}

type WarehouseList struct {
	Warehouses []Warehouse `json:"warehouses"`
}

type ApiKeyEntitlement struct {
	Scopes []string `json:"scopes,omitempty"`
	Namespaces []string `json:"namespaces,omitempty"`
	Claims []string `json:"claims,omitempty"`
	SecretRef *SecretKeyRef `json:"secretRef,omitempty"`
}

type ApiKeyEntitlements map[string]ApiKeyEntitlement

type ApiKeyPhase string

type ApiKey struct {
	KeyID string `json:"keyId"`
	Name string `json:"name"`
	Owner string `json:"owner,omitempty"`
	Description string `json:"description,omitempty"`
	Entitlements ApiKeyEntitlements `json:"entitlements"`
	ExpiresAfter string `json:"expiresAfter,omitempty"`
	Phase ApiKeyPhase `json:"phase"`
	CreatedAt string `json:"createdAt"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	RevokedAt string `json:"revokedAt,omitempty"`
	LastSeenAt string `json:"lastSeenAt,omitempty"`
	LookupHash string `json:"lookupHash,omitempty"`
	SecretRef map[string]interface{} `json:"secretRef,omitempty"`
}

type ApiKeyList struct {
	Keys []ApiKey `json:"keys"`
}

type MintKeyRequest struct {
	Name string `json:"name"`
	Owner string `json:"owner,omitempty"`
	Description string `json:"description,omitempty"`
	Entitlements ApiKeyEntitlements `json:"entitlements,omitempty"`
	ExpiresAfter string `json:"expiresAfter,omitempty"`
}

type MintKeyResponse struct {
	KeyID string `json:"keyId"`
	Name string `json:"name"`
	Owner string `json:"owner,omitempty"`
	Description string `json:"description,omitempty"`
	Entitlements ApiKeyEntitlements `json:"entitlements"`
	ExpiresAfter string `json:"expiresAfter,omitempty"`
	Phase ApiKeyPhase `json:"phase"`
	CreatedAt string `json:"createdAt"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	Token string `json:"token"`
}

type AuthenticateKeyRequest struct {
	Token string `json:"token"`
}

type AuthenticateKeyResponse struct {
	KeyID string `json:"keyId"`
	Name string `json:"name"`
	Owner string `json:"owner,omitempty"`
	Entitlements ApiKeyEntitlements `json:"entitlements"`
	ExpiresAt string `json:"expiresAt,omitempty"`
}

type VerifyKeyResponse struct {
	KeyID string `json:"keyId"`
	Name string `json:"name"`
	Owner string `json:"owner,omitempty"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	IssuerKeyID string `json:"issuerKeyId,omitempty"`
	Entitlements ApiKeyEntitlements `json:"entitlements"`
}
