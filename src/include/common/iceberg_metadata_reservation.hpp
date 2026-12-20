#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//! Admission for metadata held in containers that cannot use the buffer allocator.
//! Cached metadata can outlive its connection, so use the database's buffer manager.
class IcebergMetadataReservation {
public:
	explicit IcebergMetadataReservation(DatabaseInstance &db) : manager(BufferManager::GetBufferManager(db)) {
	}
	explicit IcebergMetadataReservation(ClientContext &context)
	    : IcebergMetadataReservation(DatabaseInstance::GetDatabase(context)) {
	}
	IcebergMetadataReservation(const IcebergMetadataReservation &) = delete;
	IcebergMetadataReservation &operator=(const IcebergMetadataReservation &) = delete;
	IcebergMetadataReservation(IcebergMetadataReservation &&other) noexcept : manager(other.manager), size(other.size) {
		other.size = 0;
	}
	~IcebergMetadataReservation() {
		if (size) {
			manager.FreeReservedMemory(size);
		}
	}

	IcebergMetadataReservation EmptyLike() const {
		return IcebergMetadataReservation(manager);
	}

	idx_t GetSize() const {
		return size;
	}

	void Grow(idx_t bytes) {
		if (bytes > NumericLimits<int64_t>::Maximum() - size) {
			throw OutOfMemoryException("Iceberg metadata reservation exceeds the maximum allocation size");
		}
		Resize(size + bytes);
	}

	void Resize(idx_t new_size) {
		if (new_size > size) {
			if (new_size > NumericLimits<int64_t>::Maximum()) {
				throw OutOfMemoryException("Iceberg metadata reservation exceeds the maximum allocation size");
			}
			manager.ReserveMemory(new_size - size);
		} else if (new_size < size) {
			manager.FreeReservedMemory(size - new_size);
		}
		size = new_size;
	}

	//! Give part of an existing reservation to a new owner without going through admission again.
	IcebergMetadataReservation Split(idx_t bytes) {
		if (bytes > size) {
			throw InternalException("Cannot split more than the reserved Iceberg metadata memory");
		}
		auto result = EmptyLike();
		result.size = bytes;
		size -= bytes;
		return result;
	}

	//! Transfer an existing charge alongside the storage it covers.
	void Merge(IcebergMetadataReservation &&other) {
		D_ASSERT(&manager == &other.manager);
		D_ASSERT(this != &other);
		size += other.size;
		other.size = 0;
	}

private:
	explicit IcebergMetadataReservation(BufferManager &manager) : manager(manager) {
	}

	BufferManager &manager;
	idx_t size = 0;
};

} // namespace duckdb
