#include "catalog/iceberg_catalog_backend.hpp"

namespace duckdb {

IcebergCredentialVending::~IcebergCredentialVending() {
}

IcebergServerScanRequest::~IcebergServerScanRequest() {
}

IcebergServerScanPlanning::~IcebergServerScanPlanning() {
}

IcebergCatalogBackend::IcebergCatalogBackend(IcebergBackendType type) : type(type) {
}

IcebergCatalogBackend::~IcebergCatalogBackend() {
}

IcebergNamespace IcebergCatalogBackend::ParseNamespace(const string &schema_name) const {
	return IcebergNamespace::Parse(schema_name);
}

namespace {

class DirectTableLoad : public IcebergTableLoad {
public:
	DirectTableLoad(IcebergCatalogBackend &backend, IcebergEntryId id)
	    : IcebergTableLoad(std::move(id)), backend(backend) {
	}

	IcebergCatalogResult<shared_ptr<const IcebergLoadedTable>> Execute(ClientContext &context) override {
		return backend.LoadTable(context, id);
	}

private:
	IcebergCatalogBackend &backend;
};

} // namespace

unique_ptr<IcebergTableLoad> IcebergCatalogBackend::CreateTableLoad(IcebergEntryId id) {
	if (auto cache = GetTableCache()) {
		return cache->PrepareLoad(std::move(id));
	}
	return make_uniq<DirectTableLoad>(*this, std::move(id));
}

IcebergCatalogResult<shared_ptr<const IcebergLoadedView>> IcebergCatalogBackend::LoadView(ClientContext &context,
                                                                                          const IcebergEntryId &id) {
	return IcebergCatalogError(
	    IcebergCatalogStatus::UNSUPPORTED,
	    ErrorData(ExceptionType::NOT_IMPLEMENTED, StringUtil::Format("The Iceberg %s does not support views", Name())));
}

const case_insensitive_map_t<string> &IcebergCatalogBackend::GetCatalogProperties() const {
	static const case_insensitive_map_t<string> NO_PROPERTIES;
	return NO_PROPERTIES;
}

void IcebergCatalogBackend::Abort(ClientContext &context, IcebergCommitPlan &plan) {
}

void IcebergCatalogBackend::OnDetach(ClientContext &context) {
}

} // namespace duckdb
